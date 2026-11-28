use s3s::{S3Error, S3Result};
use tracing::instrument;

pub(super) mod blobs;
pub(super) mod buckets;
pub(super) mod multipart;
pub(super) mod objects;

pub(super) use super::{
    MultipartCompletion, MultipartUploadStateUpdate, ObjectListRow, ObjectVersionRow, ObjectWrite,
    PutCondition,
};

/// S3 metadata repository over one shared redb store.
pub(crate) struct Repository {
    pub(crate) store: crate::storage::Store,
}

impl Repository {
    #[instrument(skip(store), level = "debug")]
    pub(crate) async fn init(
        store: crate::storage::Store,
    ) -> Result<Self, crate::storage::StoreError> {
        Ok(Self { store })
    }

    /// The `size` columns are 32-bit. Reject anything larger instead of
    /// silently truncating it with `as u32`.
    pub(super) fn checked_size(size: u64) -> S3Result<u32> {
        super::Repository::checked_size(size)
    }

    /// Fail when a test fault is active. Always a no-op in production.
    pub(super) fn inject(&self, fault: crate::storage::Fault) -> S3Result<()> {
        if self.store.fault(fault) {
            return Err(S3Error::internal_error(std::io::Error::other(
                "injected storage failure",
            )));
        }

        Ok(())
    }
}

impl From<crate::storage::StoreError> for S3Error {
    fn from(err: crate::storage::StoreError) -> Self {
        S3Error::internal_error(err)
    }
}

/// Convert a redb or JSON result into an S3 result.
pub(super) trait StoreResultExt<T> {
    /// Map any stored error to an S3 internal error.
    fn store(self) -> S3Result<T>;
}

impl<T, E> StoreResultExt<T> for Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn store(self) -> S3Result<T> {
        self.map_err(S3Error::internal_error)
    }
}
