use std::collections::HashMap;

use chrono::{DateTime, Utc};
use s3s::{S3Error, S3ErrorCode, S3Result};
use tracing::instrument;

mod redb;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod sql;

#[cfg(all(test, any(feature = "sqlite", feature = "postgres")))]
mod parity;

/// Precondition for a compare-and-swap object write.
pub(crate) enum PutCondition {
    None,
    /// If-Match with a specific `ETag`: write only if the object exists
    /// and its stored `ETag` matches. Missing object → `NoSuchKey`.
    IfMatch(String),
    /// If-Match: * — write only if the object exists.
    IfMatchAny,
    /// If-None-Match: * — create-only. Any existing object returns 412.
    IfNoneMatchAny,
    /// If-None-Match with a specific `ETag`: fail only if the object exists
    /// and its stored `ETag` matches.
    IfNoneMatch(String),
}

/// Field bundle for writing an object row.
pub(crate) struct ObjectWrite {
    pub size: u64,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    pub content: serde_json::Value,
    /// x-amz-meta-* map as a JSON object. Empty object when none.
    pub user_metadata: serde_json::Value,
    /// Client-provided checksums as a JSON object keyed by algorithm.
    /// empty object when none.
    pub checksums: serde_json::Value,
    /// Object tag-set as JSON array of {key, value}. Empty array when none.
    pub tags: serde_json::Value,
}

/// Return blob ids stored in an object content document.
pub(crate) fn object_blob_ids_from_content(content: &serde_json::Value) -> Vec<String> {
    content
        .get("item")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            item.get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

/// Field bundle for writing an in-progress multipart upload's state row.
///
/// Three of these are positional JSON payloads, so a swapped pair would
/// compile cleanly and silently corrupt the upload. Naming the fields keeps
/// every call site self-checking.
#[derive(Debug)]
pub(crate) struct MultipartUploadStateUpdate {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) upload_id: String,
    pub(crate) content_type: Option<String>,
    /// x-amz-meta-* map as a JSON object. Empty object when none.
    pub(crate) user_metadata: serde_json::Value,
    /// Object tag-set as a JSON array of {key, value}. Empty array when none.
    pub(crate) tags: serde_json::Value,
    pub(crate) checksum_algorithm: Option<String>,
    pub(crate) checksum_type: Option<String>,
    pub(crate) content: serde_json::Value,
}

/// Field bundle for completing one upload: the upload identity, the content
/// the caller built the object from, the object write, and the references
/// the completion retires.
pub(crate) struct MultipartCompletion {
    pub(crate) bucket: String,
    pub(crate) key: String,
    pub(crate) upload_id: String,
    /// Raw state content the object was built from.
    pub(crate) expected_content: serde_json::Value,
    pub(crate) data: ObjectWrite,
    pub(crate) condition: PutCondition,
    /// Parts left out of the completed object.
    pub(crate) release_ids: Vec<String>,
}

/// One row of a `ListObjects` or `ListObjectsV2` page.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "sqlite", feature = "postgres"),
    derive(sea_orm::FromQueryResult)
)]
pub(crate) struct ObjectListRow {
    /// The key. It is also the `next_marker` cursor. It is also the input to
    /// the handler's `CommonPrefix` rollup.
    pub id: String,
    pub size: u32,
    pub last_modified: DateTime<Utc>,
}

/// One row of a `ListObjectVersions` page.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "sqlite", feature = "postgres"),
    derive(sea_orm::FromQueryResult)
)]
pub(crate) struct ObjectVersionRow {
    /// The key. It is also the `next_key_marker` cursor. It is also the
    /// `CommonPrefix` input.
    pub id: String,
    /// Also the `next_version_id_marker` cursor.
    pub version_id: String,
    pub is_latest: bool,
    /// Splits the page into versions and delete markers.
    pub is_delete_marker: bool,
    pub size: u32,
    pub last_modified: DateTime<Utc>,
    /// Rendered as the version's `e_tag`.
    pub etag: Option<String>,
}

/// An S3 metadata repository over one metadata store.
pub(crate) enum Repository {
    Redb(redb::Repository),
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    Sql(sql::Repository),
}

impl Repository {
    /// Open the repository and create the schema it needs.
    #[instrument(skip(store), level = "debug")]
    pub(crate) async fn init(
        store: crate::storage::MetadataStore,
    ) -> Result<Self, crate::storage::StoreError> {
        match store {
            crate::storage::MetadataStore::Redb(store) => {
                Ok(Self::Redb(redb::Repository::init(store).await?))
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            crate::storage::MetadataStore::Sql(db) => {
                Ok(Self::Sql(sql::Repository::init((*db).clone()).await?))
            }
        }
    }

    /// The redb store behind this repository. Test support only.
    ///
    /// # Panics
    ///
    /// Panics when the repository uses the SQL backend.
    #[cfg(test)]
    pub(crate) fn redb_store(&self) -> &crate::storage::Store {
        match self {
            Self::Redb(repo) => &repo.store,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(_) => panic!("the test requested the redb store from a SQL repository"),
        }
    }

    /// The `size` columns are 32-bit. Reject anything larger instead of
    /// silently truncating it with `as u32`.
    pub(super) fn checked_size(size: u64) -> S3Result<u32> {
        u32::try_from(size).map_err(|_| S3Error::new(S3ErrorCode::EntityTooLarge))
    }

    pub(crate) async fn get_bucket_versioning(&self, bucket: &str) -> S3Result<Option<String>> {
        match self {
            Self::Redb(repo) => repo.get_bucket_versioning(bucket).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_bucket_versioning(bucket).await,
        }
    }

    pub(crate) async fn put_bucket_versioning(
        &self,
        bucket: &str,
        status: Option<String>,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.put_bucket_versioning(bucket, status).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.put_bucket_versioning(bucket, status).await,
        }
    }

    pub(crate) async fn create_bucket(&self, name: String, region: Option<String>) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.create_bucket(name, region).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.create_bucket(name, region).await,
        }
    }

    pub(crate) async fn list_buckets(&self) -> S3Result<Vec<crate::storage::BucketRow>> {
        match self {
            Self::Redb(repo) => repo.list_buckets().await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.list_buckets().await,
        }
    }

    pub(crate) async fn delete_bucket(&self, name: &str) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.delete_bucket(name).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.delete_bucket(name).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn get_bucket_object_count(&self, name: &str) -> S3Result<u64> {
        match self {
            Self::Redb(repo) => repo.get_bucket_object_count(name).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_bucket_object_count(name).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn bucket_exists(&self, name: &str) -> S3Result<bool> {
        match self {
            Self::Redb(repo) => repo.bucket_exists(name).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.bucket_exists(name).await,
        }
    }

    pub(crate) async fn get_bucket(&self, name: &str) -> S3Result<crate::storage::BucketRow> {
        match self {
            Self::Redb(repo) => repo.get_bucket(name).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_bucket(name).await,
        }
    }

    pub(crate) async fn get_object_version(
        &self,
        bucket: &str,
        key: &str,
        version_id: &str,
    ) -> S3Result<crate::storage::ObjectRow> {
        match self {
            Self::Redb(repo) => repo.get_object_version(bucket, key, version_id).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_object_version(bucket, key, version_id).await,
        }
    }

    pub(crate) async fn cas_put_object(
        &self,
        bucket: String,
        key: String,
        data: ObjectWrite,
        condition: PutCondition,
    ) -> S3Result<(String, Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => repo.cas_put_object(bucket, key, data, condition).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.cas_put_object(bucket, key, data, condition).await,
        }
    }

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
        match self {
            Self::Redb(repo) => {
                repo.publish_object_with_new_blob(blob_id, publish_id, bucket, key, data, condition)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.publish_object_with_new_blob(blob_id, publish_id, bucket, key, data, condition)
                    .await
            }
        }
    }

    pub(crate) async fn set_object_tags_versioned(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
        tags: serde_json::Value,
    ) -> S3Result<Option<String>> {
        match self {
            Self::Redb(repo) => {
                repo.set_object_tags_versioned(bucket, key, version_id, tags)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.set_object_tags_versioned(bucket, key, version_id, tags)
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn latest_version_id(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<String>> {
        match self {
            Self::Redb(repo) => repo.latest_version_id(bucket, key).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.latest_version_id(bucket, key).await,
        }
    }

    pub(crate) async fn get_latest_raw(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<crate::storage::ObjectRow>> {
        match self {
            Self::Redb(repo) => repo.get_latest_raw(bucket, key).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_latest_raw(bucket, key).await,
        }
    }

    pub(crate) async fn upsert_object(
        &self,
        bucket: String,
        key: String,
        data: ObjectWrite,
    ) -> S3Result<(String, Vec<String>, bool, DateTime<Utc>)> {
        match self {
            Self::Redb(repo) => repo.upsert_object(bucket, key, data).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.upsert_object(bucket, key, data).await,
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn object_exists(&self, bucket: &str, key: &str) -> S3Result<bool> {
        match self {
            Self::Redb(repo) => repo.object_exists(bucket, key).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.object_exists(bucket, key).await,
        }
    }

    pub(crate) async fn get_object(
        &self,
        bucket: &str,
        key: &str,
    ) -> S3Result<crate::storage::ObjectRow> {
        match self {
            Self::Redb(repo) => repo.get_object(bucket, key).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_object(bucket, key).await,
        }
    }

    pub(crate) async fn delete_object_versioned(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<(Option<crate::storage::ObjectRow>, bool)> {
        match self {
            Self::Redb(repo) => repo.delete_object_versioned(bucket, key, version_id).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.delete_object_versioned(bucket, key, version_id).await,
        }
    }

    pub(crate) async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<String>,
        delimiter: Option<String>,
        marker: Option<String>,
        limit: u64,
    ) -> S3Result<Vec<ObjectListRow>> {
        match self {
            Self::Redb(repo) => {
                repo.list_objects(bucket, prefix, delimiter, marker, limit)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.list_objects(bucket, prefix, delimiter, marker, limit)
                    .await
            }
        }
    }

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
        match self {
            Self::Redb(repo) => {
                repo.list_object_versions(
                    bucket,
                    prefix,
                    delimiter,
                    key_marker,
                    version_id_marker,
                    max_keys,
                )
                .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.list_object_versions(
                    bucket,
                    prefix,
                    delimiter,
                    key_marker,
                    version_id_marker,
                    max_keys,
                )
                .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn set_version_last_modified_for_test(
        &self,
        bucket: &str,
        key: &str,
        version_id: &str,
        at: DateTime<Utc>,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => {
                repo.set_version_last_modified_for_test(
                    bucket.to_owned(),
                    key.to_owned(),
                    version_id.to_owned(),
                    at,
                )
                .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.set_version_last_modified_for_test(bucket, key, version_id, at)
                    .await
            }
        }
    }

    pub(crate) async fn register_new_blob(&self, id: String, size: u64) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.register_new_blob(id, size).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.register_new_blob(id, size).await,
        }
    }

    pub(crate) async fn record_publish_intent(
        &self,
        publish_id: String,
        bucket_id: String,
        object_id: String,
        size: u64,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => {
                repo.record_publish_intent(publish_id, bucket_id, object_id, size)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.record_publish_intent(publish_id, bucket_id, object_id, size)
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn resolve_publish_intent(
        &self,
        publish_id: &str,
        blob_id: String,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.resolve_publish_intent(publish_id, blob_id).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.resolve_publish_intent(publish_id, blob_id).await,
        }
    }

    pub(crate) async fn pending_publish_intents(
        &self,
        older_than: DateTime<Utc>,
        limit: u64,
    ) -> S3Result<Vec<crate::storage::PublishIntentRow>> {
        match self {
            Self::Redb(repo) => repo.pending_publish_intents(older_than, limit).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.pending_publish_intents(older_than, limit).await,
        }
    }

    pub(crate) async fn mark_publish_intents_attempted(
        &self,
        publish_ids: &[String],
        attempted_at: DateTime<Utc>,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => {
                repo.mark_publish_intents_attempted(publish_ids, attempted_at)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.mark_publish_intents_attempted(publish_ids, attempted_at)
                    .await
            }
        }
    }

    pub(crate) async fn clear_publish_intents(&self, publish_ids: &[String]) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.clear_publish_intents(publish_ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.clear_publish_intents(publish_ids).await,
        }
    }

    pub(crate) async fn acquire_blob_refs(&self, items: &[(String, u64)]) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.acquire_blob_refs(items).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.acquire_blob_refs(items).await,
        }
    }

    pub(crate) async fn release_blob_refs(&self, ids: &[String]) -> S3Result<Vec<String>> {
        match self {
            Self::Redb(repo) => repo.release_blob_refs(ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.release_blob_refs(ids).await,
        }
    }

    pub(crate) async fn claim_released_blob_rows(&self, ids: &[String]) -> S3Result<Vec<String>> {
        match self {
            Self::Redb(repo) => repo.claim_released_blob_rows(ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.claim_released_blob_rows(ids).await,
        }
    }

    pub(crate) async fn restore_released_blob_rows(&self, ids: &[String]) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.restore_released_blob_rows(ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.restore_released_blob_rows(ids).await,
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn blob_ref_count(&self, id: &str) -> S3Result<i64> {
        match self {
            Self::Redb(repo) => repo.blob_ref_count(id).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.blob_ref_count(id).await,
        }
    }

    pub(crate) async fn blob_ref_counts(&self, ids: &[String]) -> S3Result<HashMap<String, i64>> {
        match self {
            Self::Redb(repo) => repo.blob_ref_counts(ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.blob_ref_counts(ids).await,
        }
    }

    pub(crate) async fn delete_released_blob_rows(&self, ids: &[String]) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.delete_released_blob_rows(ids).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.delete_released_blob_rows(ids).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn orphan_blob_ids(
        &self,
        older_than: DateTime<Utc>,
    ) -> S3Result<(Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => repo.orphan_blob_ids(older_than).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.orphan_blob_ids(older_than).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn orphan_blob_ids_with_cap(
        &self,
        older_than: DateTime<Utc>,
        cap: usize,
    ) -> S3Result<(Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => repo.orphan_blob_ids_with_cap(older_than, cap).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.orphan_blob_ids_with_cap(older_than, cap).await,
        }
    }

    pub(crate) async fn claim_orphan_blob_rows(
        &self,
        older_than: DateTime<Utc>,
        recover_stale: bool,
    ) -> S3Result<(Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => repo.claim_orphan_blob_rows(older_than, recover_stale).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.claim_orphan_blob_rows(older_than, recover_stale).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn claim_orphan_blob_rows_with_cap(
        &self,
        older_than: DateTime<Utc>,
        recover_stale: bool,
        cap: usize,
    ) -> S3Result<(Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => {
                repo.claim_orphan_blob_rows_with_cap(older_than, recover_stale, cap)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.claim_orphan_blob_rows_with_cap(older_than, recover_stale, cap)
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn orphan_blob_snapshots(
        &self,
        older_than: DateTime<Utc>,
    ) -> S3Result<(Vec<(String, i64)>, bool)> {
        match self {
            Self::Redb(repo) => repo.orphan_blob_snapshots(older_than).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.orphan_blob_snapshots(older_than).await,
        }
    }

    #[cfg(test)]
    pub(crate) async fn claim_orphan_blob_snapshot_rows(
        &self,
        snapshots: &[(String, i64)],
        older_than: DateTime<Utc>,
        recover_stale: bool,
    ) -> S3Result<Vec<String>> {
        match self {
            Self::Redb(repo) => {
                repo.claim_orphan_blob_snapshot_rows(snapshots, older_than, recover_stale)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.claim_orphan_blob_snapshot_rows(snapshots, older_than, recover_stale)
                    .await
            }
        }
    }

    pub(crate) async fn delete_orphan_blob_rows(
        &self,
        ids: &[String],
        older_than: DateTime<Utc>,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.delete_orphan_blob_rows(ids, older_than).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.delete_orphan_blob_rows(ids, older_than).await,
        }
    }

    pub(crate) async fn upsert_multipart_upload_state(
        &self,
        update: MultipartUploadStateUpdate,
    ) -> S3Result<()> {
        match self {
            Self::Redb(repo) => repo.upsert_multipart_upload_state(update).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.upsert_multipart_upload_state(update).await,
        }
    }

    pub(crate) async fn list_multipart_uploads(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        key_marker: Option<&str>,
        upload_id_marker: Option<&str>,
        max_uploads: Option<i32>,
    ) -> S3Result<(Vec<crate::storage::MultipartUploadRow>, bool)> {
        match self {
            Self::Redb(repo) => {
                repo.list_multipart_uploads(
                    bucket,
                    prefix,
                    key_marker,
                    upload_id_marker,
                    max_uploads,
                )
                .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.list_multipart_uploads(
                    bucket,
                    prefix,
                    key_marker,
                    upload_id_marker,
                    max_uploads,
                )
                .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn get_bucket_upload_count(&self, bucket: &str) -> S3Result<u64> {
        match self {
            Self::Redb(repo) => repo.get_bucket_upload_count(bucket).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.get_bucket_upload_count(bucket).await,
        }
    }

    pub(crate) async fn get_multipart_upload_state(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<crate::storage::MultipartUploadRow> {
        match self {
            Self::Redb(repo) => {
                repo.get_multipart_upload_state(bucket, key, upload_id)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.get_multipart_upload_state(bucket, key, upload_id)
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn delete_multipart_upload_state(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> S3Result<Option<crate::storage::MultipartUploadRow>> {
        match self {
            Self::Redb(repo) => {
                repo.delete_multipart_upload_state(bucket, key, upload_id)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.delete_multipart_upload_state(bucket, key, upload_id)
                    .await
            }
        }
    }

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
        match self {
            Self::Redb(repo) => {
                repo.delete_multipart_upload_state_releasing_blobs(
                    bucket,
                    key,
                    upload_id,
                    extract_ids,
                )
                .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.delete_multipart_upload_state_releasing_blobs(
                    bucket,
                    key,
                    upload_id,
                    extract_ids,
                )
                .await
            }
        }
    }

    pub(crate) async fn complete_multipart_upload(
        &self,
        completion: MultipartCompletion,
    ) -> S3Result<(String, Vec<String>, bool)> {
        match self {
            Self::Redb(repo) => repo.complete_multipart_upload(completion).await,
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => repo.complete_multipart_upload(completion).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn set_multipart_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        part: crate::s3::types::MultipartUploadPart,
        resolve: Option<(&str, &str)>,
    ) -> S3Result<Vec<String>> {
        match self {
            Self::Redb(repo) => {
                repo.set_multipart_part(bucket, key, upload_id, part_number, part, resolve)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.set_multipart_part(bucket, key, upload_id, part_number, part, resolve)
                    .await
            }
        }
    }

    #[allow(dead_code)]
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
        match self {
            Self::Redb(repo) => {
                repo.cas_update_multipart_content(bucket, key, upload_id, action)
                    .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.cas_update_multipart_content(bucket, key, upload_id, action)
                    .await
            }
        }
    }

    #[allow(dead_code)]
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
        match self {
            Self::Redb(repo) => {
                repo.cas_update_multipart_content_and_resolve(
                    bucket, key, upload_id, publish_id, blob_id, action,
                )
                .await
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(repo) => {
                repo.cas_update_multipart_content_and_resolve(
                    bucket, key, upload_id, publish_id, blob_id, action,
                )
                .await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use super::*;
    use crate::storage::MetadataStore;

    async fn repo() -> Repository {
        let store = MetadataStore::in_memory().expect("store");
        Repository::init(store).await.expect("init")
    }

    fn write(etag: &str) -> ObjectWrite {
        ObjectWrite {
            size: 1,
            content_type: None,
            etag: Some(etag.into()),
            content: serde_json::json!({}),
            user_metadata: serde_json::json!({}),
            checksums: serde_json::json!({}),
            tags: serde_json::json!([]),
        }
    }

    #[tokio::test]
    async fn cas_put_if_none_match_any_rejects_second_create() {
        let repo = repo().await;

        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        repo.cas_put_object(
            "b".into(),
            "k".into(),
            write("e1"),
            PutCondition::IfNoneMatchAny,
        )
        .await
        .expect("first create-only put should succeed");

        let second = repo
            .cas_put_object(
                "b".into(),
                "k".into(),
                write("e2"),
                PutCondition::IfNoneMatchAny,
            )
            .await;

        match second {
            Ok(_) => panic!("second create-only put should fail"),
            Err(e) => {
                let msg = format!("{e:?}");
                assert!(
                    msg.contains("PreconditionFailed"),
                    "expected PreconditionFailed, got: {msg}"
                );
            }
        }
    }

    #[tokio::test]
    async fn concurrent_versioned_puts_leave_single_latest() {
        use futures::future::join_all;

        let repo = std::sync::Arc::new(repo().await);

        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");

        let futs = (0..10).map(|i| {
            let repo = repo.clone();
            async move {
                repo.cas_put_object(
                    "b".into(),
                    "k".into(),
                    write(&format!("e{i}")),
                    PutCondition::None,
                )
                .await
            }
        });
        let results = join_all(futs).await;
        assert!(
            results.iter().all(std::result::Result::is_ok),
            "all concurrent puts should succeed: {results:?}"
        );

        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, None)
            .await
            .expect("list versions");
        assert_eq!(markers, [] as [crate::s3::repo::ObjectVersionRow; 0]);
        assert_eq!(versions.len(), 10, "each put creates one version");
        assert_eq!(
            versions.iter().filter(|m| m.is_latest).count(),
            1,
            "exactly one latest"
        );

        repo.get_object("b", "k").await.expect("get latest");
    }
}
