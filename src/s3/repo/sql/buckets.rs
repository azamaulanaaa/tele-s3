use s3s::{S3Error, S3ErrorCode, S3Result};
use sea_orm::prelude::Expr;
use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, Set, SqlErr};
use tracing::instrument;

use super::Repository;
use super::entity;

impl Repository {
    pub(crate) async fn get_bucket_versioning(&self, bucket: &str) -> S3Result<Option<String>> {
        let model = self.get_bucket(bucket).await?;
        Ok(model.versioning_status)
    }

    pub(crate) async fn put_bucket_versioning(
        &self,
        bucket: &str,
        status: Option<String>,
    ) -> S3Result<()> {
        self.get_bucket(bucket).await?;

        let res = entity::bucket::Entity::update_many()
            .col_expr(
                entity::bucket::Column::VersioningStatus,
                Expr::value(status),
            )
            .filter(entity::bucket::Column::Id.eq(bucket))
            .exec(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        if res.rows_affected == 0 {
            return Err(S3Error::new(S3ErrorCode::NoSuchBucket));
        }

        Ok(())
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn create_bucket(&self, name: String, region: Option<String>) -> S3Result<()> {
        let active_model = entity::bucket::ActiveModel {
            id: Set(name),
            region: Set(region),
            created_at: Set(chrono::Local::now().to_utc()),
            versioning_status: Set(None),
        };

        entity::bucket::Entity::insert(active_model)
            .exec(&self.db)
            .await
            .map_err(|e| {
                // `DbErr::sql_err` sees through both `Exec` and `Query`, so the
                // unique-constraint failure reaches us as
                // `UniqueConstraintViolation` whichever driver path raised it.
                let conflict = matches!(e.sql_err(), Some(SqlErr::UniqueConstraintViolation(_)));

                if conflict {
                    S3Error::new(S3ErrorCode::BucketAlreadyExists)
                } else {
                    S3Error::internal_error(e)
                }
            })?;

        Ok(())
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn list_buckets(&self) -> S3Result<Vec<crate::storage::BucketRow>> {
        let buckets = entity::bucket::Entity::find()
            .all(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(buckets.into_iter().map(Into::into).collect())
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn delete_bucket(&self, name: &str) -> S3Result<()> {
        let name = name.to_owned();
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<()> = async {
            crate::storage::lock_bucket(&txn, &name)
                .await
                .map_err(S3Error::internal_error)?;
            let exists = entity::bucket::Entity::find_by_id(name.clone())
                .one(&txn)
                .await
                .map_err(S3Error::internal_error)?
                .is_some();
            if !exists {
                return Err(S3Error::new(S3ErrorCode::NoSuchBucket));
            }

            let object_count = entity::object::Entity::find()
                .filter(entity::object::Column::BucketId.eq(&name))
                .count(&txn)
                .await
                .map_err(S3Error::internal_error)?;
            if object_count > 0 {
                return Err(S3Error::new(S3ErrorCode::BucketNotEmpty));
            }

            let upload_count = entity::multipart_upload_state::Entity::find()
                .filter(entity::multipart_upload_state::Column::BucketId.eq(&name))
                .count(&txn)
                .await
                .map_err(S3Error::internal_error)?;
            if upload_count > 0 {
                return Err(S3Error::new(S3ErrorCode::BucketNotEmpty));
            }

            let deleted = entity::bucket::Entity::delete_by_id(name)
                .exec(&txn)
                .await
                .map_err(S3Error::internal_error)?;
            if deleted.rows_affected == 0 {
                return Err(S3Error::new(S3ErrorCode::NoSuchBucket));
            }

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

    #[instrument(skip(self), level = "debug", err)]
    #[cfg(test)]
    pub(crate) async fn get_bucket_object_count(&self, name: &str) -> S3Result<u64> {
        // Count all versions including delete markers. The bucket is not empty
        // when any version exists.
        let object_count = entity::object::Entity::find()
            .filter(entity::object::Column::BucketId.eq(name))
            .count(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(object_count)
    }

    #[instrument(skip(self), level = "debug", err)]
    #[cfg(test)]
    pub(crate) async fn bucket_exists(&self, name: &str) -> S3Result<bool> {
        let bucket_exists = entity::bucket::Entity::find_by_id(name)
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?
            .is_some();

        Ok(bucket_exists)
    }

    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn get_bucket(&self, name: &str) -> S3Result<crate::storage::BucketRow> {
        let bucket = entity::bucket::Entity::find_by_id(name)
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchBucket))?;

        Ok(bucket.into())
    }
}
