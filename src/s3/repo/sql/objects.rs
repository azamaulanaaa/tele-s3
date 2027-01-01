use std::collections::HashSet;

use s3s::{S3Error, S3ErrorCode, S3Result};
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, ExprTrait, QueryFilter, QueryOrder,
    QuerySelect, QueryTrait, Set,
    prelude::Expr,
    sea_query::{IntoCondition, OnConflict, Query},
};
use tracing::instrument;

use super::Repository;
use super::entity;
use super::{ObjectWrite, PutCondition};
use crate::s3::objects::{MAX_KEYS_CEILING, common_prefix_for};
use crate::s3::repo::{ObjectListRow, ObjectVersionRow};
use crate::storage::{BucketRow, ObjectRow};

/// Columns that `list_objects` projects.
const LIST_OBJECT_COLUMNS: [entity::object::Column; 3] = [
    entity::object::Column::Id,
    entity::object::Column::Size,
    entity::object::Column::LastModified,
];

/// Columns that `list_object_versions` projects.
const OBJECT_VERSION_COLUMNS: [entity::object::Column; 7] = [
    entity::object::Column::Id,
    entity::object::Column::VersionId,
    entity::object::Column::IsLatest,
    entity::object::Column::IsDeleteMarker,
    entity::object::Column::Size,
    entity::object::Column::LastModified,
    entity::object::Column::Etag,
];

/// One projected list row. The stored size is `BIGINT` and converts to the
/// public `u32` at this boundary.
#[derive(sea_orm::FromQueryResult)]
struct SqlObjectListRow {
    id: String,
    size: i64,
    last_modified: chrono::DateTime<chrono::Utc>,
}

/// One projected version row. The stored size is `BIGINT` and converts to the
/// public `u32` at this boundary.
#[derive(sea_orm::FromQueryResult)]
struct SqlObjectVersionRow {
    id: String,
    version_id: String,
    is_latest: bool,
    is_delete_marker: bool,
    size: i64,
    last_modified: chrono::DateTime<chrono::Utc>,
    etag: Option<String>,
}

/// Return the delimiter position expression and group expression for the backend.
pub(super) fn delimiter_position_expressions(
    backend: sea_orm::DbBackend,
) -> (&'static str, &'static str) {
    match backend {
        sea_orm::DbBackend::Postgres => (
            "strpos(SUBSTR(?, ?), ?)",
            "SUBSTR(?, 1, ? + strpos(SUBSTR(?, ?), ?))",
        ),
        _ => (
            "INSTR(SUBSTR(?, ?), ?)",
            "SUBSTR(?, 1, ? + INSTR(SUBSTR(?, ?), ?))",
        ),
    }
}

/// Match the keys under `prefix`. The comparison is case-sensitive and
/// includes keys after the largest Unicode scalar value.
fn prefix_matches(column: entity::object::Column, prefix: &str) -> sea_orm::sea_query::SimpleExpr {
    Expr::cust_with_exprs(
        "SUBSTR(?, 1, ?) = ?",
        [
            column.into_expr(),
            (prefix.chars().count() as i32).into(),
            prefix.to_owned().into(),
        ],
    )
}

/// Exclude keys that begin with `prefix`.
fn prefix_not_matches(
    column: entity::object::Column,
    prefix: &str,
) -> sea_orm::sea_query::SimpleExpr {
    Expr::cust_with_exprs(
        "SUBSTR(?, 1, ?) <> ?",
        [
            column.into_expr(),
            (prefix.chars().count() as i32).into(),
            prefix.to_owned().into(),
        ],
    )
}

/// Build the delete marker active model for `bucket`, `key`, and `version_id`.
fn delete_marker_active_model(
    bucket: &str,
    key: &str,
    version_id: &str,
) -> entity::object::ActiveModel {
    entity::object::ActiveModel {
        bucket_id: Set(bucket.to_string()),
        id: Set(key.to_string()),
        version_id: Set(version_id.to_string()),
        is_latest: Set(true),
        is_delete_marker: Set(true),
        size: Set(0),
        last_modified: Set(chrono::Local::now().to_utc()),
        content_type: Set(None),
        etag: Set(None),
        user_metadata: Set(serde_json::json!({})),
        tags: Set(serde_json::json!([])),
        checksums: Set(serde_json::json!({})),
        content: Set(serde_json::json!({"item": []})),
    }
}

impl Repository {
    async fn get_latest_model(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<entity::object::Model>> {
        let m = entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(bucket))
            .filter(entity::object::Column::Id.eq(key))
            .filter(entity::object::Column::IsLatest.eq(true))
            .order_by_desc(entity::object::Column::LastModified)
            .order_by_asc(entity::object::Column::VersionId)
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(m)
    }

    pub(crate) async fn get_object_version(
        &self,
        bucket: &str,
        key: &str,
        version_id: &str,
    ) -> S3Result<ObjectRow> {
        let m = entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(bucket))
            .filter(entity::object::Column::Id.eq(key))
            .filter(entity::object::Column::VersionId.eq(version_id))
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchKey))?;

        m.try_into()
    }

    /// Atomic compare-and-swap object write.
    ///
    /// The condition check and the demote-plus-insert run in one database
    /// transaction. Concurrent writers serialize on the write lock.
    #[instrument(skip(self, data, condition), level = "debug", err)]
    pub(crate) async fn cas_put_object(
        &self,
        bucket: String,
        key: String,
        data: ObjectWrite,
        condition: PutCondition,
    ) -> S3Result<(String, Vec<String>, bool)> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result = self
            .cas_put_object_txn(&txn, bucket, key, data, condition)
            .await;

        match result {
            Ok(output) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(output)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Atomic publish. Record the new blob row, the object row, and the
    /// resolved publish intent in one transaction.
    #[instrument(skip(self, data, condition), level = "debug", err)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn publish_object_with_new_blob(
        &self,
        blob_id: String,
        publish_id: Option<&str>,
        bucket: String,
        key: String,
        data: ObjectWrite,
        condition: PutCondition,
    ) -> S3Result<(String, Vec<String>, bool)> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;
        let blob_size = data.size;

        let result = async {
            Self::insert_blob(&txn, blob_id.clone(), blob_size).await?;
            let output = self
                .cas_put_object_txn(&txn, bucket, key, data, condition)
                .await?;

            if let Some(publish_id) = publish_id {
                Self::resolve_publish_intent_txn(&txn, publish_id, blob_id).await?;
            }

            Ok(output)
        }
        .await;

        match result {
            Ok(output) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(output)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    pub(super) async fn cas_put_object_txn(
        &self,
        txn: &DatabaseTransaction,
        bucket: String,
        key: String,
        data: ObjectWrite,
        condition: PutCondition,
    ) -> S3Result<(String, Vec<String>, bool)> {
        // PostgreSQL does not make two readers wait. Lock the bucket first,
        // then take the per-key lock before the condition read, so the read
        // and insert see one writer at a time. This is a no-op on SQLite.
        crate::storage::lock_bucket(txn, &bucket)
            .await
            .map_err(S3Error::internal_error)?;
        crate::storage::lock_object_key(txn, &bucket, &key)
            .await
            .map_err(S3Error::internal_error)?;

        let bucket_model = Self::get_bucket_txn(txn, &bucket).await?;
        let versioning = bucket_model.versioning_status.clone();

        let now = chrono::Local::now().to_utc();

        let latest_opt = Self::get_latest_model_txn(txn, &bucket, &key).await?;
        let exists_not_deleted = latest_opt.as_ref().is_some_and(|m| !m.is_delete_marker);
        let current_etag = if exists_not_deleted {
            latest_opt.as_ref().and_then(|m| m.etag.clone())
        } else {
            None
        };

        match &condition {
            PutCondition::IfMatch(expected) => {
                if !exists_not_deleted {
                    return Err(S3Error::new(S3ErrorCode::NoSuchKey));
                }
                if current_etag.as_deref() != Some(expected.as_str()) {
                    return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                }
            }
            PutCondition::IfMatchAny => {
                if !exists_not_deleted {
                    return Err(S3Error::new(S3ErrorCode::NoSuchKey));
                }
            }
            PutCondition::IfNoneMatchAny => {
                if exists_not_deleted {
                    return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                }
            }
            PutCondition::IfNoneMatch(expected) => {
                if exists_not_deleted && current_etag.as_deref() == Some(expected.as_str()) {
                    return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                }
            }
            PutCondition::None => {}
        }

        self.put_object_internal(txn, bucket, key, data, versioning, now)
            .await
    }

    async fn get_bucket_txn(txn: &DatabaseTransaction, name: &str) -> S3Result<BucketRow> {
        let bucket = entity::bucket::Entity::find_by_id(name)
            .one(txn)
            .await
            .map_err(S3Error::internal_error)?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchBucket))?;

        Ok(bucket.into())
    }

    async fn get_latest_model_txn(
        txn: &DatabaseTransaction,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<entity::object::Model>> {
        let m = entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(bucket))
            .filter(entity::object::Column::Id.eq(key))
            .filter(entity::object::Column::IsLatest.eq(true))
            .order_by_desc(entity::object::Column::LastModified)
            .order_by_asc(entity::object::Column::VersionId)
            .one(txn)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(m)
    }

    async fn removed_null_blob_ids(
        txn: &DatabaseTransaction,
        bucket: &str,
        key: &str,
    ) -> S3Result<Vec<String>> {
        let old = entity::object::Entity::find_by_id((
            bucket.to_string(),
            key.to_string(),
            "null".to_string(),
        ))
        .one(txn)
        .await
        .map_err(S3Error::internal_error)?;
        Ok(old
            .map(|model| super::super::object_blob_ids_from_content(&model.content))
            .unwrap_or_default())
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_object_internal(
        &self,
        txn: &DatabaseTransaction,
        bucket: String,
        key: String,
        data: ObjectWrite,
        versioning: Option<String>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<(String, Vec<String>, bool)> {
        let versioned = versioning.is_some();
        if versioning.is_none() {
            let removed_ids = Self::removed_null_blob_ids(txn, &bucket, &key).await?;
            let version_id = "null".to_string();
            let active_model = entity::object::ActiveModel {
                bucket_id: Set(bucket),
                id: Set(key),
                version_id: Set(version_id.clone()),
                is_latest: Set(true),
                is_delete_marker: Set(false),
                size: Set(i64::from(Self::checked_size(data.size)?)),
                last_modified: Set(now),
                content_type: Set(data.content_type),
                etag: Set(data.etag),
                user_metadata: Set(data.user_metadata),
                tags: Set(data.tags),
                checksums: Set(data.checksums),
                content: Set(data.content),
            };

            entity::object::Entity::insert(active_model)
                .on_conflict(
                    OnConflict::columns([
                        entity::object::Column::BucketId,
                        entity::object::Column::Id,
                        entity::object::Column::VersionId,
                    ])
                    .update_columns([
                        entity::object::Column::Size,
                        entity::object::Column::LastModified,
                        entity::object::Column::ContentType,
                        entity::object::Column::Etag,
                        entity::object::Column::Content,
                        entity::object::Column::UserMetadata,
                        entity::object::Column::Tags,
                        entity::object::Column::Checksums,
                        entity::object::Column::IsLatest,
                        entity::object::Column::IsDeleteMarker,
                    ])
                    .to_owned(),
                )
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            Ok((version_id, removed_ids, versioned))
        } else if versioning.as_deref() == Some("Enabled") {
            let version_id = uuid::Uuid::new_v4().to_string();

            entity::object::Entity::update_many()
                .col_expr(entity::object::Column::IsLatest, Expr::value(false))
                .filter(entity::object::Column::BucketId.eq(bucket.clone()))
                .filter(entity::object::Column::Id.eq(key.clone()))
                .filter(entity::object::Column::IsLatest.eq(true))
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            let active_model = entity::object::ActiveModel {
                bucket_id: Set(bucket),
                id: Set(key),
                version_id: Set(version_id.clone()),
                is_latest: Set(true),
                is_delete_marker: Set(false),
                size: Set(i64::from(Self::checked_size(data.size)?)),
                last_modified: Set(now),
                content_type: Set(data.content_type),
                etag: Set(data.etag),
                user_metadata: Set(data.user_metadata),
                tags: Set(data.tags),
                checksums: Set(data.checksums),
                content: Set(data.content),
            };

            entity::object::Entity::insert(active_model)
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            Ok((version_id, Vec::new(), versioned))
        } else {
            let removed_ids = Self::removed_null_blob_ids(txn, &bucket, &key).await?;
            // Demote the old latest. The null version becomes latest again.
            entity::object::Entity::update_many()
                .col_expr(entity::object::Column::IsLatest, Expr::value(false))
                .filter(entity::object::Column::BucketId.eq(bucket.clone()))
                .filter(entity::object::Column::Id.eq(key.clone()))
                .filter(entity::object::Column::IsLatest.eq(true))
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            let version_id = "null".to_string();
            let active_model = entity::object::ActiveModel {
                bucket_id: Set(bucket),
                id: Set(key),
                version_id: Set(version_id.clone()),
                is_latest: Set(true),
                is_delete_marker: Set(false),
                size: Set(i64::from(Self::checked_size(data.size)?)),
                last_modified: Set(now),
                content_type: Set(data.content_type),
                etag: Set(data.etag),
                user_metadata: Set(data.user_metadata),
                tags: Set(data.tags),
                checksums: Set(data.checksums),
                content: Set(data.content),
            };

            entity::object::Entity::insert(active_model)
                .on_conflict(
                    OnConflict::columns([
                        entity::object::Column::BucketId,
                        entity::object::Column::Id,
                        entity::object::Column::VersionId,
                    ])
                    .update_columns([
                        entity::object::Column::Size,
                        entity::object::Column::LastModified,
                        entity::object::Column::ContentType,
                        entity::object::Column::Etag,
                        entity::object::Column::Content,
                        entity::object::Column::UserMetadata,
                        entity::object::Column::Tags,
                        entity::object::Column::Checksums,
                        entity::object::Column::IsLatest,
                        entity::object::Column::IsDeleteMarker,
                    ])
                    .to_owned(),
                )
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            Ok((version_id, removed_ids, versioned))
        }
    }

    pub(crate) async fn set_object_tags_versioned(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
        tags: serde_json::Value,
    ) -> S3Result<Option<String>> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;
        crate::storage::lock_bucket(&txn, bucket)
            .await
            .map_err(S3Error::internal_error)?;
        crate::storage::lock_object_key(&txn, bucket, key)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<Option<String>> = async {
            let bucket_model = Self::get_bucket_txn(&txn, bucket).await?;
            let versioned = bucket_model.versioning_status.is_some();
            let mut target_query = entity::object::Entity::find()
                .filter(entity::object::Column::BucketId.eq(bucket))
                .filter(entity::object::Column::Id.eq(key));
            if let Some(vid) = version_id {
                target_query = target_query.filter(entity::object::Column::VersionId.eq(vid));
            } else {
                target_query = target_query.filter(entity::object::Column::IsLatest.eq(true));
            }
            let model = target_query
                .one(&txn)
                .await
                .map_err(S3Error::internal_error)?
                .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchKey))?;
            let response_version_id = if version_id.is_some() || versioned {
                Some(model.version_id.clone())
            } else {
                None
            };
            entity::object::Entity::update_many()
                .col_expr(entity::object::Column::Tags, Expr::value(tags))
                .filter(entity::object::Column::BucketId.eq(bucket))
                .filter(entity::object::Column::Id.eq(key))
                .filter(entity::object::Column::VersionId.eq(model.version_id))
                .exec(&txn)
                .await
                .map_err(S3Error::internal_error)?;
            Ok(response_version_id)
        }
        .await;

        match result {
            Ok(response_version_id) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(response_version_id)
            }
            Err(err) => {
                let _ = txn.rollback().await;
                Err(err)
            }
        }
    }

    /// Version id of the current latest entry for a key, if any.
    #[cfg(test)]
    pub(crate) async fn latest_version_id(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<String>> {
        Ok(self
            .get_latest_model(bucket, key)
            .await?
            .map(|m| m.version_id))
    }

    /// Latest version row, even if it is a delete marker.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn get_latest_raw(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<ObjectRow>> {
        self.get_latest_model(bucket, key)
            .await?
            .map(TryInto::try_into)
            .transpose()
    }

    #[instrument(skip(self, data), level = "debug", err)]
    pub(crate) async fn upsert_object(
        &self,
        bucket: String,
        key: String,
        data: ObjectWrite,
    ) -> S3Result<(String, Vec<String>, bool, chrono::DateTime<chrono::Utc>)> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        crate::storage::lock_bucket(&txn, &bucket)
            .await
            .map_err(S3Error::internal_error)?;
        crate::storage::lock_object_key(&txn, &bucket, &key)
            .await
            .map_err(S3Error::internal_error)?;

        let bucket_model = Self::get_bucket_txn(&txn, &bucket).await?;
        let versioning = bucket_model.versioning_status;
        let now = chrono::Local::now().to_utc();
        let result = self
            .put_object_internal(&txn, bucket, key, data, versioning, now)
            .await
            .map(|(version_id, removed, versioned)| (version_id, removed, versioned, now));

        match result {
            Ok(output) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(output)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    #[allow(dead_code)]
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn object_exists(&self, bucket: &str, key: &str) -> S3Result<bool> {
        let m = self.get_latest_model(bucket, key).await?;

        Ok(m.is_some_and(|v| !v.is_delete_marker))
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn get_object(&self, bucket: &str, key: &str) -> S3Result<ObjectRow> {
        let m = self
            .get_latest_model(bucket, key)
            .await?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchKey))?;
        if m.is_delete_marker {
            return Err(S3Error::new(S3ErrorCode::NoSuchKey));
        }

        m.try_into()
    }

    /// Versioned delete.
    ///
    /// If `version_id` is Some, the code permanently deletes that version.
    /// If None, the code creates a delete marker for Enabled or Suspended
    /// versioning. For Suspended versioning, the marker has version id `null`
    /// and the code removes the old null version. For an unversioned bucket,
    /// the code deletes the null version.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn delete_object_versioned(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<(Option<ObjectRow>, bool)> {
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        crate::storage::lock_bucket(&txn, bucket)
            .await
            .map_err(S3Error::internal_error)?;
        crate::storage::lock_object_key(&txn, bucket, key)
            .await
            .map_err(S3Error::internal_error)?;

        let result = self
            .delete_object_versioned_txn(&txn, bucket, key, version_id)
            .await;

        match result {
            Ok(out) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(out)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    async fn delete_object_versioned_txn(
        &self,
        txn: &DatabaseTransaction,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<(Option<ObjectRow>, bool)> {
        let bucket_model = Self::get_bucket_txn(txn, bucket).await?;
        let status = bucket_model.versioning_status;
        if let Some(vid) = version_id {
            let model_opt = entity::object::Entity::find()
                .filter(entity::object::Column::BucketId.eq(bucket))
                .filter(entity::object::Column::Id.eq(key))
                .filter(entity::object::Column::VersionId.eq(vid))
                .one(txn)
                .await
                .map_err(S3Error::internal_error)?;

            let Some(model) = model_opt else {
                return Ok((None, false));
            };

            let was_latest = model.is_latest;

            entity::object::Entity::delete_many()
                .filter(entity::object::Column::BucketId.eq(bucket))
                .filter(entity::object::Column::Id.eq(key))
                .filter(entity::object::Column::VersionId.eq(vid))
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

            if was_latest {
                let next = entity::object::Entity::find()
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .order_by_desc(entity::object::Column::LastModified)
                    .order_by_asc(entity::object::Column::VersionId)
                    .one(txn)
                    .await
                    .map_err(S3Error::internal_error)?;
                if let Some(next_model) = next {
                    entity::object::Entity::update_many()
                        .col_expr(entity::object::Column::IsLatest, Expr::value(true))
                        .filter(entity::object::Column::BucketId.eq(bucket))
                        .filter(entity::object::Column::Id.eq(key))
                        .filter(entity::object::Column::VersionId.eq(next_model.version_id.clone()))
                        .exec(txn)
                        .await
                        .map_err(S3Error::internal_error)?;
                }
            }

            Ok((Some(model.try_into()?), false))
        } else {
            if status.is_none() {
                let m = entity::object::Entity::find()
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::VersionId.eq("null"))
                    .one(txn)
                    .await
                    .map_err(S3Error::internal_error)?;
                if let Some(model) = m.clone() {
                    entity::object::Entity::delete_many()
                        .filter(entity::object::Column::BucketId.eq(bucket))
                        .filter(entity::object::Column::Id.eq(key))
                        .filter(entity::object::Column::VersionId.eq("null"))
                        .exec(txn)
                        .await
                        .map_err(S3Error::internal_error)?;
                    Ok((Some(model.try_into()?), false))
                } else {
                    // No such key. S3 delete is idempotent.
                    Ok((None, false))
                }
            } else if status.as_deref() == Some("Suspended") {
                let removed = entity::object::Entity::find()
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::VersionId.eq("null"))
                    .one(txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                entity::object::Entity::update_many()
                    .col_expr(entity::object::Column::IsLatest, Expr::value(false))
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::IsLatest.eq(true))
                    .exec(txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                entity::object::Entity::delete_many()
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::VersionId.eq("null"))
                    .exec(txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                entity::object::Entity::insert(delete_marker_active_model(bucket, key, "null"))
                    .exec(txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                let row = match removed {
                    Some(model) => model,
                    None => entity::object::Entity::find()
                        .filter(entity::object::Column::BucketId.eq(bucket))
                        .filter(entity::object::Column::Id.eq(key))
                        .filter(entity::object::Column::VersionId.eq("null"))
                        .one(txn)
                        .await
                        .map_err(S3Error::internal_error)?
                        .ok_or_else(|| {
                            S3Error::internal_error(std::io::Error::other(
                                "delete marker vanished immediately after insert",
                            ))
                        })?,
                };

                Ok((Some(row.try_into()?), true))
            } else {
                let version_id = uuid::Uuid::new_v4().to_string();

                entity::object::Entity::update_many()
                    .col_expr(entity::object::Column::IsLatest, Expr::value(false))
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::IsLatest.eq(true))
                    .exec(txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                entity::object::Entity::insert(delete_marker_active_model(
                    bucket,
                    key,
                    &version_id,
                ))
                .exec(txn)
                .await
                .map_err(S3Error::internal_error)?;

                // Read the marker back so the caller gets the row as stored.
                let marker_model = entity::object::Entity::find()
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(key))
                    .filter(entity::object::Column::VersionId.eq(version_id))
                    .one(txn)
                    .await
                    .map_err(S3Error::internal_error)?
                    .ok_or_else(|| {
                        S3Error::internal_error(std::io::Error::other(
                            "delete marker vanished immediately after insert",
                        ))
                    })?;

                Ok((Some(marker_model.try_into()?), true))
            }
        }
    }

    /// Filter and order half of [`Self::list_objects`].
    fn list_objects_query(
        bucket: &str,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        marker: Option<&str>,
        backend: sea_orm::DbBackend,
    ) -> sea_orm::Select<entity::object::Entity> {
        let (delimiter_position, group_position) = delimiter_position_expressions(backend);
        let marker_prefix = match (marker, delimiter) {
            (Some(marker), Some(delimiter)) => {
                common_prefix_for(marker, prefix.unwrap_or_default(), delimiter)
            }
            _ => None,
        };
        let mut query = entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(bucket))
            .filter(entity::object::Column::IsLatest.eq(true))
            .filter(entity::object::Column::IsDeleteMarker.eq(false))
            .filter(
                Condition::all()
                    .add_option(marker.map(|marker| entity::object::Column::Id.gt(marker)))
                    .add_option(prefix.map(|prefix| entity::object::Column::Id.gte(prefix)))
                    .add_option(
                        prefix.map(|prefix| prefix_matches(entity::object::Column::Id, prefix)),
                    )
                    .add_option(
                        marker_prefix
                            .as_deref()
                            .map(|prefix| prefix_not_matches(entity::object::Column::Id, prefix)),
                    ),
            )
            .order_by_asc(entity::object::Column::Id);

        if let Some(delimiter) = delimiter {
            let prefix_len = super::query_prefix_len(prefix.map_or(0, |p| p.chars().count()));

            query = query.filter(
                Condition::any()
                    .add(
                        Expr::cust_with_exprs(
                            delimiter_position,
                            [
                                entity::object::Column::Id.into_expr(),
                                (prefix_len + 1).into(),
                                delimiter.to_owned().into(),
                            ],
                        )
                        .eq(0),
                    )
                    .add(
                        entity::object::Column::Id.in_subquery(
                            Query::select()
                                .expr(entity::object::Column::Id.min())
                                .from(entity::object::Entity)
                                .distinct()
                                .cond_where(
                                    Condition::all()
                                        .add(entity::object::Column::BucketId.eq(bucket))
                                        .add(entity::object::Column::IsLatest.eq(true))
                                        .add(entity::object::Column::IsDeleteMarker.eq(false))
                                        .add_option(
                                            marker.map(|marker| {
                                                entity::object::Column::Id.gt(marker)
                                            }),
                                        )
                                        .add_option(
                                            prefix.map(|prefix| {
                                                entity::object::Column::Id.gte(prefix)
                                            }),
                                        )
                                        .add_option(prefix.map(|prefix| {
                                            prefix_matches(entity::object::Column::Id, prefix)
                                        }))
                                        .add_option(marker_prefix.as_deref().map(|prefix| {
                                            prefix_not_matches(entity::object::Column::Id, prefix)
                                        }))
                                        .add(
                                            Expr::cust_with_exprs(
                                                delimiter_position,
                                                [
                                                    entity::object::Column::Id.into_expr(),
                                                    (prefix_len + 1).into(),
                                                    delimiter.to_owned().into(),
                                                ],
                                            )
                                            .ne(0),
                                        ),
                                )
                                .add_group_by([Expr::cust_with_exprs(
                                    group_position,
                                    [
                                        entity::object::Column::Id.into_expr(),
                                        prefix_len.into(),
                                        entity::object::Column::Id.into_expr(),
                                        (prefix_len + 1).into(),
                                        delimiter.to_owned().into(),
                                    ],
                                )])
                                .to_owned(),
                        ),
                    ),
            );
        }

        query
    }

    /// List the latest, non-delete-marker version of every key in a page.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<String>,
        delimiter: Option<String>,
        marker: Option<String>,
        limit: u64,
    ) -> S3Result<Vec<ObjectListRow>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let rows = Self::list_objects_query(
            bucket,
            prefix.as_deref(),
            delimiter.as_deref(),
            marker.as_deref(),
            self.db.get_database_backend(),
        )
        .select_only()
        .columns(LIST_OBJECT_COLUMNS)
        .limit(Some(limit))
        .into_model::<SqlObjectListRow>()
        .all(&self.db)
        .await
        .map_err(S3Error::internal_error)?;

        rows.into_iter()
            .map(|row| {
                Ok(ObjectListRow {
                    id: row.id,
                    size: super::stored_size(row.size)?,
                    last_modified: row.last_modified,
                })
            })
            .collect()
    }

    /// Build the bounded page query for [`Self::list_object_versions`].
    fn object_versions_page_query(
        bucket: &str,
        prefix: Option<&str>,
        key_marker: Option<&str>,
        version_cursor: Option<(String, chrono::DateTime<chrono::Utc>, String)>,
        batch_cursor: Option<(String, chrono::DateTime<chrono::Utc>, String)>,
        limit: u64,
    ) -> sea_orm::Select<entity::object::Entity> {
        entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(bucket))
            // "Strictly after the cursor": rows past the marker key, plus the
            // marker key's own later versions in version-listing order.
            .filter(match version_cursor {
                Some((km, marker_modified, marker_version)) => Condition::any()
                    .add(entity::object::Column::Id.gt(km.clone()))
                    .add(
                        Condition::all().add(entity::object::Column::Id.eq(km)).add(
                            Condition::any()
                                .add(entity::object::Column::LastModified.lt(marker_modified))
                                .add(
                                    Condition::all()
                                        .add(
                                            entity::object::Column::LastModified
                                                .eq(marker_modified),
                                        )
                                        .add(entity::object::Column::VersionId.gt(marker_version)),
                                ),
                        ),
                    )
                    .into_condition(),
                None => key_marker.map_or_else(
                    || Condition::all().into_condition(),
                    |km| entity::object::Column::Id.gt(km).into_condition(),
                ),
            })
            // Internal batch cursor uses the complete row order.
            .filter(match batch_cursor {
                Some((id, last_modified, version_id)) => Condition::any()
                    .add(entity::object::Column::Id.gt(id.clone()))
                    .add(
                        Condition::all()
                            .add(entity::object::Column::Id.eq(id.clone()))
                            .add(entity::object::Column::LastModified.lt(last_modified)),
                    )
                    .add(
                        Condition::all()
                            .add(entity::object::Column::Id.eq(id))
                            .add(entity::object::Column::LastModified.eq(last_modified))
                            .add(entity::object::Column::VersionId.gt(version_id)),
                    )
                    .into_condition(),
                None => Condition::all().into_condition(),
            })
            .order_by_asc(entity::object::Column::Id)
            .order_by_desc(entity::object::Column::LastModified)
            // Final tiebreaker: makes the page order total.
            .order_by_asc(entity::object::Column::VersionId)
            .limit(limit)
            .apply_if(prefix, |query, p| {
                query
                    .filter(entity::object::Column::Id.gte(p))
                    .filter(prefix_matches(entity::object::Column::Id, p))
            })
    }

    /// List one page of a bucket's object versions.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn list_object_versions(
        &self,
        bucket: &str,
        prefix: Option<String>,
        delimiter: Option<String>,
        key_marker: Option<String>,
        version_id_marker: Option<String>,
        max_keys: Option<i32>,
    ) -> S3Result<(Vec<ObjectVersionRow>, Vec<ObjectVersionRow>)> {
        const RAW_BATCH: u64 = 512;

        let limit = usize::try_from(max_keys.unwrap_or(MAX_KEYS_CEILING))
            .map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;
        if limit == 0 {
            return Ok((Vec::new(), Vec::new()));
        }

        // Resolve the version cursor to its sort position first: a primary-key
        // probe. An unresolvable marker degrades to the key-only boundary.
        let version_cursor = match (key_marker.as_deref(), version_id_marker.as_deref()) {
            (Some(km), Some(vid)) => {
                let cursor_at = entity::object::Entity::find()
                    .select_only()
                    .column(entity::object::Column::LastModified)
                    .filter(entity::object::Column::BucketId.eq(bucket))
                    .filter(entity::object::Column::Id.eq(km))
                    .filter(entity::object::Column::VersionId.eq(vid))
                    .into_tuple::<(chrono::DateTime<chrono::Utc>,)>()
                    .one(&self.db)
                    .await
                    .map_err(S3Error::internal_error)?;
                cursor_at.map(|(last_modified,)| (km.to_owned(), last_modified, vid.to_owned()))
            }
            _ => None,
        };
        let marker_prefix = match (key_marker.as_deref(), delimiter.as_deref()) {
            (Some(marker), Some(delimiter)) => {
                common_prefix_for(marker, prefix.as_deref().unwrap_or_default(), delimiter)
            }
            _ => None,
        };

        let mut rows = Vec::new();
        let mut rolled = HashSet::new();
        let mut batch_cursor: Option<(String, chrono::DateTime<chrono::Utc>, String)> = None;
        loop {
            let query = Self::object_versions_page_query(
                bucket,
                prefix.as_deref(),
                key_marker.as_deref(),
                version_cursor.clone(),
                batch_cursor.clone(),
                RAW_BATCH,
            );

            let page = query
                .select_only()
                .columns(OBJECT_VERSION_COLUMNS)
                .into_model::<SqlObjectVersionRow>()
                .all(&self.db)
                .await
                .map_err(S3Error::internal_error)?;
            let page_len = page.len();
            let mut last_cursor = None;

            for row in page {
                last_cursor = Some((row.id.clone(), row.last_modified, row.version_id.clone()));
                let row = ObjectVersionRow {
                    id: row.id,
                    version_id: row.version_id,
                    is_latest: row.is_latest,
                    is_delete_marker: row.is_delete_marker,
                    size: super::stored_size(row.size)?,
                    last_modified: row.last_modified,
                    etag: row.etag,
                };
                if let Some(delimiter) = delimiter.as_deref()
                    && let Some(common) =
                        common_prefix_for(&row.id, prefix.as_deref().unwrap_or_default(), delimiter)
                {
                    if marker_prefix.as_deref() == Some(common.as_str()) {
                        continue;
                    }
                    if !rolled.insert(common) {
                        continue;
                    }
                }
                rows.push(row);
                if rows.len() >= limit {
                    break;
                }
            }

            if rows.len() >= limit || page_len < RAW_BATCH as usize {
                break;
            }
            batch_cursor = last_cursor;
            if batch_cursor.is_none() {
                break;
            }
        }

        let mut versions = Vec::new();
        let mut delete_markers = Vec::new();
        for row in rows {
            if row.is_delete_marker {
                delete_markers.push(row);
            } else {
                versions.push(row);
            }
        }

        Ok((versions, delete_markers))
    }

    #[cfg(test)]
    pub(crate) async fn set_version_last_modified_for_test(
        &self,
        bucket: &str,
        key: &str,
        version_id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<()> {
        entity::object::Entity::update_many()
            .col_expr(entity::object::Column::LastModified, Expr::value(at))
            .filter(entity::object::Column::BucketId.eq(bucket))
            .filter(entity::object::Column::Id.eq(key))
            .filter(entity::object::Column::VersionId.eq(version_id))
            .exec(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(())
    }
}
