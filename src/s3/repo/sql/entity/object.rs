use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "s3_object")]
pub(crate) struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub bucket_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub version_id: String,
    pub is_latest: bool,
    pub is_delete_marker: bool,
    /// Object size in bytes. The database column is `BIGINT` on PostgreSQL.
    /// The public row type keeps `u32` and converts at this boundary.
    pub size: i64,
    pub last_modified: chrono::DateTime<chrono::Utc>,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    /// The `x-amz-meta-*` headers, stored as a JSON object of string
    /// key/value pairs.
    pub user_metadata: serde_json::Value,
    /// The object tagging set, stored as a JSON array of {key, value}
    /// pairs.
    pub tags: serde_json::Value,
    /// Client-provided checksums, stored as a JSON object keyed by
    /// algorithm (e.g. {"sha256": "<base64>"}).
    pub checksums: serde_json::Value,
    pub content: serde_json::Value,
}

impl ActiveModelBehavior for ActiveModel {}
