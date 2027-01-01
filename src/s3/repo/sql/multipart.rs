use std::collections::BTreeMap;

use s3s::{S3Error, S3ErrorCode, S3Result};
#[cfg(test)]
use sea_orm::PaginatorTrait;
use sea_orm::prelude::Expr;
use sea_orm::sea_query::{IntoCondition, OnConflict};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    QueryTrait, Set,
};
use tracing::instrument;

use super::Repository;
use super::entity;
use super::{MultipartCompletion, MultipartUploadStateUpdate};
use crate::s3::objects::checked_max_uploads;
use crate::s3::types::MultipartUploadPart;
use crate::storage::MultipartUploadRow;

/// Match the keys under `prefix`. The comparison is case-sensitive and
/// includes keys after the largest Unicode scalar value.
fn prefix_matches(
    column: entity::multipart_upload_state::Column,
    prefix: &str,
) -> sea_orm::sea_query::SimpleExpr {
    Expr::cust_with_exprs(
        "SUBSTR(?, 1, ?) = ?",
        [
            column.into_expr(),
            (prefix.chars().count() as i32).into(),
            prefix.to_owned().into(),
        ],
    )
}

impl Repository {
    async fn lock_upload_state(
        txn: &sea_orm::DatabaseTransaction,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<()> {
        crate::storage::lock_multipart_upload(txn, bucket, key, upload_id)
            .await
            .map_err(S3Error::internal_error)
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn upsert_multipart_upload_state(
        &self,
        update: MultipartUploadStateUpdate,
    ) -> S3Result<()> {
        let MultipartUploadStateUpdate {
            bucket,
            key,
            upload_id,
            content_type,
            user_metadata,
            tags,
            checksum_algorithm,
            checksum_type,
            content,
        } = update;

        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<()> = async {
            crate::storage::lock_bucket(&txn, &bucket)
                .await
                .map_err(S3Error::internal_error)?;
            Self::lock_upload_state(&txn, &bucket, &key, &upload_id).await?;
            let active_model = entity::multipart_upload_state::ActiveModel {
                bucket_id: Set(bucket),
                object_id: Set(key),
                upload_id: Set(upload_id),
                content_type: Set(content_type),
                user_metadata: Set(user_metadata),
                tags: Set(Some(tags)),
                checksum_algorithm: Set(checksum_algorithm),
                checksum_type: Set(checksum_type),
                initiated_at: Set(Some(chrono::Local::now().to_utc())),
                content: Set(content),
            };

            entity::multipart_upload_state::Entity::insert(active_model)
                .on_conflict(
                    OnConflict::columns([
                        entity::multipart_upload_state::Column::BucketId,
                        entity::multipart_upload_state::Column::ObjectId,
                        entity::multipart_upload_state::Column::UploadId,
                    ])
                    .update_columns([
                        entity::multipart_upload_state::Column::ContentType,
                        entity::multipart_upload_state::Column::Tags,
                        entity::multipart_upload_state::Column::ChecksumAlgorithm,
                        entity::multipart_upload_state::Column::ChecksumType,
                        entity::multipart_upload_state::Column::Content,
                    ])
                    .to_owned(),
                )
                .exec(&txn)
                .await
                .map_err(S3Error::internal_error)?;

            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(())
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Build the bounded page query for [`Self::list_multipart_uploads`].
    fn multipart_uploads_page_query(
        bucket: &str,
        prefix: Option<&str>,
        key_marker: Option<&str>,
        upload_id_marker: Option<&str>,
        fetch_max: u64,
    ) -> sea_orm::Select<entity::multipart_upload_state::Entity> {
        entity::multipart_upload_state::Entity::find()
            .filter(entity::multipart_upload_state::Column::BucketId.eq(bucket))
            // "Strictly after the cursor": rows past the marked key, plus the
            // marked key's uploads after the marked upload.
            .filter(match (key_marker, upload_id_marker) {
                (Some(km), Some(uid)) => Condition::any()
                    .add(entity::multipart_upload_state::Column::ObjectId.gt(km))
                    .add(
                        Condition::all()
                            .add(entity::multipart_upload_state::Column::ObjectId.eq(km))
                            .add(entity::multipart_upload_state::Column::UploadId.gt(uid)),
                    )
                    .into_condition(),
                (km, _) => km.map_or_else(
                    || Condition::all().into_condition(),
                    |km| {
                        entity::multipart_upload_state::Column::ObjectId
                            .gt(km)
                            .into_condition()
                    },
                ),
            })
            .order_by_asc(entity::multipart_upload_state::Column::ObjectId)
            .order_by_asc(entity::multipart_upload_state::Column::UploadId)
            .limit(fetch_max)
            .apply_if(prefix, |query, p| {
                query
                    .filter(entity::multipart_upload_state::Column::ObjectId.gte(p))
                    .filter(prefix_matches(
                        entity::multipart_upload_state::Column::ObjectId,
                        p,
                    ))
            })
    }

    /// List one page of the bucket's in-flight multipart uploads.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn list_multipart_uploads(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        key_marker: Option<&str>,
        upload_id_marker: Option<&str>,
        max_uploads: Option<i32>,
    ) -> S3Result<(Vec<MultipartUploadRow>, bool)> {
        let max_uploads = checked_max_uploads(max_uploads)?;
        let limit =
            usize::try_from(max_uploads).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;
        // Fetch-limit + 1: the sentinel row is dropped before returning.
        let fetch_max = limit.saturating_add(1);

        let query = Self::multipart_uploads_page_query(
            bucket,
            prefix,
            key_marker,
            upload_id_marker,
            fetch_max as u64,
        );

        let mut models = query.all(&self.db).await.map_err(S3Error::internal_error)?;

        let is_truncated = models.len() > limit;
        if is_truncated {
            models.truncate(limit);
        }

        Ok((models.into_iter().map(Into::into).collect(), is_truncated))
    }

    #[instrument(skip(self), level = "debug", err)]
    #[cfg(test)]
    pub(crate) async fn get_bucket_upload_count(&self, bucket: &str) -> S3Result<u64> {
        let count = entity::multipart_upload_state::Entity::find()
            .filter(entity::multipart_upload_state::Column::BucketId.eq(bucket))
            .count(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(count)
    }

    pub(crate) async fn get_multipart_upload_state(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<MultipartUploadRow> {
        let model = Self::find_multipart_upload_state(&self.db, bucket, key, upload_id).await?;

        Ok(model.into())
    }

    async fn find_multipart_upload_state<C: ConnectionTrait>(
        conn: &C,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<entity::multipart_upload_state::Model> {
        let model = entity::multipart_upload_state::Entity::find_by_id((
            bucket.to_string(),
            key.to_string(),
            upload_id.to_string(),
        ))
        .one(conn)
        .await
        .map_err(S3Error::internal_error)?
        .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchUpload))?;

        Ok(model)
    }

    /// Delete one upload state without changing its blob references.
    #[cfg(test)]
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn delete_multipart_upload_state(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<Option<MultipartUploadRow>> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<Option<MultipartUploadRow>> = async {
            Self::lock_upload_state(&txn, bucket, key, upload_id).await?;
            let model = entity::multipart_upload_state::Entity::find_by_id((
                bucket.to_string(),
                key.to_string(),
                upload_id.to_string(),
            ))
            .one(&txn)
            .await
            .map_err(S3Error::internal_error)?;
            let Some(model) = model else {
                return Ok(None);
            };
            let deleted = entity::multipart_upload_state::Entity::delete_by_id((
                model.bucket_id.clone(),
                model.object_id.clone(),
                model.upload_id.clone(),
            ))
            .exec(&txn)
            .await
            .map_err(S3Error::internal_error)?;
            if deleted.rows_affected != 1 {
                return Err(S3Error::new(S3ErrorCode::InternalError));
            }

            Ok(Some(model.into()))
        }
        .await;

        match result {
            Ok(model) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(model)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Delete one upload state and drop its blob references in one
    /// transaction.
    #[instrument(skip(self, extract_ids), level = "debug", err)]
    pub(crate) async fn delete_multipart_upload_state_releasing_blobs<F>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        extract_ids: F,
    ) -> S3Result<Option<Vec<String>>>
    where
        F: FnOnce(&serde_json::Value) -> S3Result<Vec<String>> + Send + 'static,
    {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<Option<Vec<String>>> = async {
            Self::lock_upload_state(&txn, bucket, key, upload_id).await?;
            let model = entity::multipart_upload_state::Entity::find_by_id((
                bucket.to_string(),
                key.to_string(),
                upload_id.to_string(),
            ))
            .one(&txn)
            .await
            .map_err(S3Error::internal_error)?;

            let Some(model) = model else {
                return Ok(None);
            };

            let ids = extract_ids(&model.content)?;
            let released = Self::release_blob_refs_on(&txn, &ids).await?;

            entity::multipart_upload_state::Entity::delete_by_id((
                model.bucket_id,
                model.object_id,
                model.upload_id,
            ))
            .exec(&txn)
            .await
            .map_err(S3Error::internal_error)?;

            Ok(Some(released))
        }
        .await;

        match result {
            Ok(Some(released)) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(Some(released))
            }
            Ok(None) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Ok(None)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Publish a completed object and delete its upload state in one
    /// transaction.
    #[instrument(skip(self, completion), level = "debug", err)]
    pub(crate) async fn complete_multipart_upload(
        &self,
        completion: MultipartCompletion,
    ) -> S3Result<(String, Vec<String>, bool)> {
        let MultipartCompletion {
            bucket,
            key,
            upload_id,
            expected_content,
            data,
            condition,
            release_ids,
        } = completion;

        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<(String, Vec<String>, bool)> = async {
            crate::storage::lock_bucket(&txn, &bucket)
                .await
                .map_err(S3Error::internal_error)?;
            Self::lock_upload_state(&txn, &bucket, &key, &upload_id).await?;
            let model = entity::multipart_upload_state::Entity::find_by_id((
                bucket.clone(),
                key.clone(),
                upload_id.clone(),
            ))
            .one(&txn)
            .await
            .map_err(S3Error::internal_error)?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchUpload))?;

            if model.content != expected_content {
                return Err(S3Error::new(S3ErrorCode::InternalError));
            }

            let (version_id, removed_ids, versioned) = self
                .cas_put_object_txn(&txn, bucket, key, data, condition)
                .await?;

            let deleted = entity::multipart_upload_state::Entity::delete_many()
                .filter(
                    entity::multipart_upload_state::Column::BucketId.eq(model.bucket_id.clone()),
                )
                .filter(
                    entity::multipart_upload_state::Column::ObjectId.eq(model.object_id.clone()),
                )
                .filter(
                    entity::multipart_upload_state::Column::UploadId.eq(model.upload_id.clone()),
                )
                .filter(entity::multipart_upload_state::Column::Content.eq(expected_content))
                .exec(&txn)
                .await
                .map_err(S3Error::internal_error)?;

            if deleted.rows_affected != 1 {
                return Err(S3Error::new(S3ErrorCode::InternalError));
            }

            let mut all_release_ids = release_ids;
            all_release_ids.extend(removed_ids);
            let released = Self::release_blob_refs_on(&txn, &all_release_ids).await?;

            Ok((version_id, released, versioned))
        }
        .await;

        match result {
            Ok((version_id, released, versioned)) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok((version_id, released, versioned))
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Store one part and release the references of the part it replaces in
    /// one transaction.
    #[instrument(skip(self, part), level = "debug", err)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn set_multipart_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        part: MultipartUploadPart,
        resolve: Option<(&str, &str)>,
    ) -> S3Result<Vec<String>> {
        const MAX_ATTEMPTS: usize = 8;

        for _ in 0..MAX_ATTEMPTS {
            let txn = crate::storage::begin_write(&self.db)
                .await
                .map_err(S3Error::internal_error)?;

            let result: S3Result<Option<Vec<String>>> = async {
                Self::lock_upload_state(&txn, bucket, key, upload_id).await?;
                let model = entity::multipart_upload_state::Entity::find_by_id((
                    bucket.to_string(),
                    key.to_string(),
                    upload_id.to_string(),
                ))
                .one(&txn)
                .await
                .map_err(S3Error::internal_error)?
                .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchUpload))?;

                let mut parts: BTreeMap<i32, MultipartUploadPart> =
                    serde_json::from_value(model.content.clone())
                        .map_err(S3Error::internal_error)?;

                let previous = parts.insert(part_number, part.clone());
                let new_content = serde_json::to_value(&parts).map_err(S3Error::internal_error)?;

                if new_content != model.content {
                    let update = entity::multipart_upload_state::Entity::update_many()
                        .col_expr(
                            entity::multipart_upload_state::Column::Content,
                            Expr::value(new_content),
                        )
                        .filter(entity::multipart_upload_state::Column::BucketId.eq(bucket))
                        .filter(entity::multipart_upload_state::Column::ObjectId.eq(key))
                        .filter(entity::multipart_upload_state::Column::UploadId.eq(upload_id))
                        .filter(
                            entity::multipart_upload_state::Column::Content
                                .eq(model.content.clone()),
                        )
                        .exec(&txn)
                        .await
                        .map_err(S3Error::internal_error)?;

                    if update.rows_affected == 0 {
                        // Another writer changed the content. Retry from its
                        // new value.
                        return Ok(None);
                    }
                }

                let released = match previous {
                    Some(previous) => {
                        let ids: Vec<String> = previous
                            .metadata_items
                            .into_iter()
                            .map(|item| item.id)
                            .collect();
                        Self::release_blob_refs_on(&txn, &ids).await?
                    }
                    None => Vec::new(),
                };

                // The part update and its publish-intent resolution commit
                // together.
                if let Some((publish_id, blob_id)) = resolve {
                    Self::resolve_publish_intent_txn(&txn, publish_id, blob_id.to_string()).await?;
                }

                Ok(Some(released))
            }
            .await;

            match result {
                Ok(Some(released)) => {
                    txn.commit().await.map_err(S3Error::internal_error)?;
                    return Ok(released);
                }
                Ok(None) => {
                    txn.rollback().await.map_err(S3Error::internal_error)?;
                }
                Err(err) => {
                    txn.rollback().await.map_err(S3Error::internal_error)?;
                    return Err(err);
                }
            }
        }

        Err(S3Error::internal_error(std::io::Error::other(format!(
            "multipart upload state changed concurrently {MAX_ATTEMPTS} times"
        ))))
    }

    #[allow(dead_code)]
    #[instrument(skip(self, action), level = "debug", err)]
    pub(crate) async fn cas_update_multipart_content<F>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        action: F,
    ) -> S3Result<()>
    where
        F: FnMut(&mut serde_json::Value) -> S3Result<()> + Send + 'static,
    {
        self.cas_update_multipart_content_inner(bucket, key, upload_id, None, action)
            .await
    }

    /// Commit a part update and resolve its publish intent in one transaction.
    #[allow(dead_code)]
    #[instrument(skip(self, action), level = "debug", err)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn cas_update_multipart_content_and_resolve<F>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        publish_id: &str,
        blob_id: &str,
        action: F,
    ) -> S3Result<()>
    where
        F: FnMut(&mut serde_json::Value) -> S3Result<()> + Send + 'static,
    {
        self.cas_update_multipart_content_inner(
            bucket,
            key,
            upload_id,
            Some((publish_id, blob_id)),
            action,
        )
        .await
    }

    async fn cas_update_multipart_content_inner<F>(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        resolve: Option<(&str, &str)>,
        mut action: F,
    ) -> S3Result<()>
    where
        F: FnMut(&mut serde_json::Value) -> S3Result<()> + Send + 'static,
    {
        const MAX_ATTEMPTS: usize = 8;

        for _ in 0..MAX_ATTEMPTS {
            let txn = crate::storage::begin_write(&self.db)
                .await
                .map_err(S3Error::internal_error)?;

            let result: S3Result<bool> = async {
                Self::lock_upload_state(&txn, bucket, key, upload_id).await?;
                let model = Self::find_multipart_upload_state(&txn, bucket, key, upload_id).await?;

                let mut new_content = model.content.clone();
                action(&mut new_content)?;

                if new_content != model.content {
                    let result = entity::multipart_upload_state::Entity::update_many()
                        .col_expr(
                            entity::multipart_upload_state::Column::Content,
                            Expr::value(new_content),
                        )
                        .filter(entity::multipart_upload_state::Column::BucketId.eq(bucket))
                        .filter(entity::multipart_upload_state::Column::ObjectId.eq(key))
                        .filter(entity::multipart_upload_state::Column::UploadId.eq(upload_id))
                        .filter(
                            entity::multipart_upload_state::Column::Content
                                .eq(model.content.clone()),
                        )
                        .exec(&txn)
                        .await
                        .map_err(S3Error::internal_error)?;

                    if result.rows_affected != 1 {
                        return Ok(false);
                    }
                }

                if let Some((publish_id, blob_id)) = resolve {
                    Self::resolve_publish_intent_txn(&txn, publish_id, blob_id.to_string()).await?;
                }

                Ok(true)
            }
            .await;

            match result {
                Ok(true) => {
                    txn.commit().await.map_err(S3Error::internal_error)?;
                    return Ok(());
                }
                Ok(false) => {
                    txn.rollback().await.map_err(S3Error::internal_error)?;
                }
                Err(err) => {
                    txn.rollback().await.map_err(S3Error::internal_error)?;
                    return Err(err);
                }
            }
        }

        Err(S3Error::internal_error(std::io::Error::other(format!(
            "multipart upload state changed concurrently {MAX_ATTEMPTS} times"
        ))))
    }
}
