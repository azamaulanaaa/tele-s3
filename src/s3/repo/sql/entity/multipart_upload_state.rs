use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "s3_multipart_upload_state")]
pub(crate) struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub bucket_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub object_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub upload_id: String,
    pub content_type: Option<String>,
    /// The `x-amz-meta-*` headers captured at `CreateMultipartUpload`. The
    /// code replays them onto the completed object.
    pub user_metadata: serde_json::Value,
    /// The tag set captured at `CreateMultipartUpload`. It is `[]` when
    /// none exists. The code replays it onto the completed object.
    pub tags: Option<serde_json::Value>,
    /// Checksum algorithm captured at creation.
    pub checksum_algorithm: Option<String>,
    /// Checksum mode captured at creation.
    pub checksum_type: Option<String>,
    /// Time the upload was initiated.
    pub initiated_at: Option<chrono::DateTime<chrono::Utc>>,
    pub content: serde_json::Value,
}

impl ActiveModelBehavior for ActiveModel {}
