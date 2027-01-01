//! S3 metadata repository over one SQL database (SQLite or PostgreSQL).
//!
//! The schema comes from the `SeaORM` entities in [`entity`]. The code syncs it
//! at start-up. The repository uses the same row types as the redb backend, so
//! callers do not see which backend is active.
//!
//! # Connection settings
//!
//! The store opens `database_url`. A SQLite value is a filesystem path. A
//! PostgreSQL value is a connection URL. Both backends use a pool of 16
//! connections. SQLite also sets these options:
//!
//! - Journal mode: WAL. Readers do not block the writer.
//! - Synchronous mode: NORMAL. This is the usual setting for WAL.
//! - Busy timeout: 10 seconds. A writer waits this long for the write lock.
//!
//! # Writer serialization
//!
//! Every SQLite write starts with `BEGIN IMMEDIATE`. SQLite lets one write
//! transaction change the file at a time. A deferred transaction would read
//! before it writes. Two writers could then both read, and one would fail when
//! it upgrades its lock. `BEGIN IMMEDIATE` takes the write lock before the
//! condition check. Other writers wait in the busy timeout. This serializes
//! writers in the same way as the redb backend.
//!
//! PostgreSQL has no `BEGIN IMMEDIATE`. Two writers could read the same latest
//! row and then both insert a latest row. Bucket-scoped writers take a bucket
//! advisory lock before any upload or object key lock. The bucket lock covers
//! bucket deletion, `cas_put_object_txn`, `upsert_object`,
//! `delete_object_versioned`, multipart upload creation, and multipart
//! completion. [`crate::storage::lock_bucket`] and
//! [`crate::storage::lock_object_key`] do nothing on the other backends.
//!
//! # Size columns
//!
//! The public row types store `size` as `u32`. The entity fields use `i64`, so
//! the PostgreSQL column is `BIGINT` and a 2 GiB object does not overflow a
//! signed `INTEGER`. [`stored_size`] converts at this boundary and rejects a
//! stored value above `u32::MAX`.

use s3s::{S3Error, S3Result};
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

/// S3 metadata repository over one SQL connection.
pub(crate) struct Repository {
    pub(super) db: DatabaseConnection,
}

impl Repository {
    /// Open the repository and sync the SQL schema.
    #[instrument(skip(db), level = "debug")]
    pub(crate) async fn init(db: DatabaseConnection) -> Result<Self, crate::storage::StoreError> {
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

/// Convert a stored `BIGINT` size to the public `u32` type.
///
/// A value above `u32::MAX` cannot come from [`Repository::checked_size`]. It
/// can only come from a row that another writer put in the database. Reject it
/// instead of truncating it.
pub(super) fn stored_size(size: i64) -> S3Result<u32> {
    u32::try_from(size).map_err(|_| {
        S3Error::internal_error(std::io::Error::other(format!(
            "stored size {size} does not fit in u32"
        )))
    })
}

/// Convert a prefix length into the `u32` that the SQL substring call uses.
///
/// A client prefix stays far below `u32::MAX` characters. Clamp longer
/// prefixes to `u32::MAX`. The query then takes the whole key instead of
/// wrapping the start position to a small value.
pub(super) fn query_prefix_len(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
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

impl TryFrom<entity::object::Model> for crate::storage::ObjectRow {
    type Error = S3Error;

    fn try_from(model: entity::object::Model) -> S3Result<Self> {
        Ok(Self {
            bucket_id: model.bucket_id,
            id: model.id,
            version_id: model.version_id,
            is_latest: model.is_latest,
            is_delete_marker: model.is_delete_marker,
            size: stored_size(model.size)?,
            last_modified: model.last_modified,
            content_type: model.content_type,
            etag: model.etag,
            user_metadata: model.user_metadata,
            tags: model.tags,
            checksums: model.checksums,
            content: model.content,
        })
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
            checksum_algorithm: model.checksum_algorithm,
            checksum_type: model.checksum_type,
            initiated_at: model.initiated_at,
            content: model.content,
        }
    }
}

impl TryFrom<entity::publish_intent::Model> for crate::storage::PublishIntentRow {
    type Error = S3Error;

    fn try_from(model: entity::publish_intent::Model) -> S3Result<Self> {
        Ok(Self {
            publish_id: model.publish_id,
            bucket_id: model.bucket_id,
            object_id: model.object_id,
            size: stored_size(model.size)?,
            blob_id: model.blob_id,
            created_at: model.created_at,
            last_attempt_at: model.last_attempt_at,
            resolved_at: model.resolved_at,
        })
    }
}

#[cfg(all(test, feature = "postgres"))]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

    use sea_orm::{DbBackend, Schema, sea_query::PostgresQueryBuilder};

    use super::entity;
    use super::objects::delimiter_position_expressions;
    use super::query_prefix_len;

    /// Render the `CREATE TABLE` statement that schema sync sends to
    /// PostgreSQL.
    fn postgres_ddl<E: sea_orm::EntityTrait>(entity: E) -> String {
        Schema::new(DbBackend::Postgres)
            .create_table_from_entity(entity)
            .to_string(PostgresQueryBuilder)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    }

    fn assert_has(sql: &str, needle: &str) {
        assert!(sql.contains(needle), "missing {needle:?} in:\n{sql}");
    }

    #[test]
    fn delimiter_position_uses_the_backend_function() {
        let (postgres_position, postgres_group) =
            delimiter_position_expressions(DbBackend::Postgres);
        assert_eq!(postgres_position, "strpos(SUBSTR(?, ?), ?)");
        assert_eq!(postgres_group, "SUBSTR(?, 1, ? + strpos(SUBSTR(?, ?), ?))");

        let (sqlite_position, sqlite_group) = delimiter_position_expressions(DbBackend::Sqlite);
        assert_eq!(sqlite_position, "INSTR(SUBSTR(?, ?), ?)");
        assert_eq!(sqlite_group, "SUBSTR(?, 1, ? + INSTR(SUBSTR(?, ?), ?))");

        let (mysql_position, _) = delimiter_position_expressions(DbBackend::MySql);
        assert_eq!(mysql_position, "INSTR(SUBSTR(?, ?), ?)");
    }

    #[test]
    fn oversized_prefix_length_clamps_to_max_u32() {
        assert_eq!(query_prefix_len(usize::MAX), u32::MAX);
        assert_eq!(query_prefix_len(7), 7);
    }

    #[test]
    fn postgres_ddl_uses_bigint_for_every_size_column() {
        let object = postgres_ddl(entity::object::Entity);
        let blob = postgres_ddl(entity::blob::Entity);
        let intent = postgres_ddl(entity::publish_intent::Entity);

        for (table, sql) in [
            ("s3_object", object.as_str()),
            ("s3_blob", blob.as_str()),
            ("s3_publish_intent", intent.as_str()),
        ] {
            assert_has(sql, "\"size\" bigint");
            assert!(
                !sql.contains("\"size\" integer"),
                "{table} has a signed 32-bit size column:\n{sql}"
            );
        }
    }

    #[test]
    fn postgres_ddl_uses_json_for_json_columns() {
        let object = postgres_ddl(entity::object::Entity);
        let multipart = postgres_ddl(entity::multipart_upload_state::Entity);

        for column in ["user_metadata", "tags", "checksums", "content"] {
            let needle = format!("\"{column}\" json");
            assert!(
                object.contains(&needle) || object.contains(&format!("\"{column}\" jsonb")),
                "s3_object has no JSON column {column:?}:\n{object}"
            );
        }
        for column in ["user_metadata", "tags", "content"] {
            assert!(
                multipart.contains(&format!("\"{column}\" json"))
                    || multipart.contains(&format!("\"{column}\" jsonb")),
                "s3_multipart_upload_state has no JSON column {column:?}:\n{multipart}"
            );
        }
    }

    #[test]
    fn postgres_ddl_keeps_the_composite_primary_keys() {
        let object = postgres_ddl(entity::object::Entity);
        let multipart = postgres_ddl(entity::multipart_upload_state::Entity);
        let bucket = postgres_ddl(entity::bucket::Entity);
        let blob = postgres_ddl(entity::blob::Entity);
        let intent = postgres_ddl(entity::publish_intent::Entity);

        assert_has(
            &object,
            "primary key (\"bucket_id\", \"id\", \"version_id\")",
        );
        assert_has(
            &multipart,
            "primary key (\"bucket_id\", \"object_id\", \"upload_id\")",
        );
        // A single-column key renders inline on its column.
        assert_has(&bucket, "\"id\" varchar not null primary key");
        assert_has(&blob, "\"id\" varchar not null primary key");
        assert_has(&intent, "\"publish_id\" varchar not null primary key");
    }
}
