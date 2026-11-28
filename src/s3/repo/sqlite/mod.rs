//! S3 metadata repository over one SQLite database.
//!
//! The schema comes from the SeaORM entities in [`entity`]. The code syncs it
//! at start-up. The repository uses the same row types as the redb backend, so
//! callers do not see which backend is active.
//!
//! # Connection settings
//!
//! The store opens `database_path` as one SQLite file. It sets these options:
//!
//! - Journal mode: WAL. Readers do not block the writer.
//! - Synchronous mode: NORMAL. This is the usual setting for WAL.
//! - Busy timeout: 10 seconds. A writer waits this long for the write lock.
//! - Pool size: 16 connections. Reads can use every connection.
//!
//! Every write starts with `BEGIN IMMEDIATE`. SQLite lets one write
//! transaction change the file at a time. A deferred transaction would read
//! before it writes. Two writers could then both read, and one would fail when
//! it upgrades its lock. `BEGIN IMMEDIATE` takes the write lock before the
//! condition check. Other writers wait in the busy timeout. This serializes
//! writers in the same way as the redb backend.

use s3s::S3Result;
use sea_orm::{DatabaseConnection, DbErr};
use tracing::instrument;

mod blobs;
mod buckets;
mod multipart;
mod objects;

pub(super) mod entity;

pub(super) use super::{
    MultipartCompletion, MultipartUploadStateUpdate, ObjectWrite, PutCondition,
};

/// S3 metadata repository over one SQLite connection.
pub(crate) struct Repository {
    pub(super) db: DatabaseConnection,
}

impl Repository {
    /// Open the repository and sync the SQLite schema.
    #[instrument(skip(db), level = "debug")]
    pub(crate) async fn init(db: DatabaseConnection) -> anyhow::Result<Self> {
        Self::sync_table(&db).await?;

        Ok(Self { db })
    }

    #[instrument(skip(db), level = "debug", err)]
    async fn sync_table(db: &DatabaseConnection) -> Result<(), DbErr> {
        db.get_schema_registry(concat!(module_path!(), "::entity"))
            .sync(db)
            .await?;

        Ok(())
    }

    /// The `size` columns are 32-bit. Reject anything larger instead of
    /// silently truncating it with `as u32`.
    pub(super) fn checked_size(size: u64) -> S3Result<u32> {
        super::Repository::checked_size(size)
    }
}

impl From<entity::bucket::Model> for crate::storage::BucketRow {
    fn from(model: entity::bucket::Model) -> Self {
        Self {
            id: model.id,
            region: model.region,
            created_at: model.created_at,
            versioning_status: model.versioning_status,
        }
    }
}

impl From<entity::object::Model> for crate::storage::ObjectRow {
    fn from(model: entity::object::Model) -> Self {
        Self {
            bucket_id: model.bucket_id,
            id: model.id,
            version_id: model.version_id,
            is_latest: model.is_latest,
            is_delete_marker: model.is_delete_marker,
            size: model.size,
            last_modified: model.last_modified,
            content_type: model.content_type,
            etag: model.etag,
            user_metadata: model.user_metadata,
            tags: model.tags,
            checksums: model.checksums,
            content: model.content,
        }
    }
}

impl From<entity::multipart_upload_state::Model> for crate::storage::MultipartUploadRow {
    fn from(model: entity::multipart_upload_state::Model) -> Self {
        Self {
            bucket_id: model.bucket_id,
            object_id: model.object_id,
            upload_id: model.upload_id,
            content_type: model.content_type,
            user_metadata: model.user_metadata,
            tags: model.tags,
            content: model.content,
        }
    }
}

impl From<entity::publish_intent::Model> for crate::storage::PublishIntentRow {
    fn from(model: entity::publish_intent::Model) -> Self {
        Self {
            publish_id: model.publish_id,
            bucket_id: model.bucket_id,
            object_id: model.object_id,
            size: model.size,
            blob_id: model.blob_id,
            created_at: model.created_at,
            resolved_at: model.resolved_at,
        }
    }
}
