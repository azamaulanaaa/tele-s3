use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use s3s::{
    S3, S3Error, S3Request, S3Response, S3Result,
    dto::{
        AbortMultipartUploadInput, AbortMultipartUploadOutput, CompleteMultipartUploadInput,
        CompleteMultipartUploadOutput, CopyObjectInput, CopyObjectOutput, CreateBucketInput,
        CreateBucketOutput, CreateMultipartUploadInput, CreateMultipartUploadOutput,
        DeleteBucketInput, DeleteBucketOutput, DeleteObjectInput, DeleteObjectOutput,
        DeleteObjectTaggingInput, DeleteObjectTaggingOutput, DeleteObjectsInput,
        DeleteObjectsOutput, GetBucketAclInput, GetBucketAclOutput, GetBucketLocationInput,
        GetBucketLocationOutput, GetBucketVersioningInput, GetBucketVersioningOutput,
        GetObjectAclInput, GetObjectAclOutput, GetObjectInput, GetObjectOutput,
        GetObjectTaggingInput, GetObjectTaggingOutput, HeadBucketInput, HeadBucketOutput,
        HeadObjectInput, HeadObjectOutput, ListBucketsInput, ListBucketsOutput,
        ListMultipartUploadsInput, ListMultipartUploadsOutput, ListObjectVersionsInput,
        ListObjectVersionsOutput, ListObjectsInput, ListObjectsOutput, ListObjectsV2Input,
        ListObjectsV2Output, ListPartsInput, ListPartsOutput, PutBucketAclInput,
        PutBucketAclOutput, PutBucketVersioningInput, PutBucketVersioningOutput, PutObjectAclInput,
        PutObjectAclOutput, PutObjectInput, PutObjectOutput, PutObjectTaggingInput,
        PutObjectTaggingOutput, UploadPartCopyInput, UploadPartCopyOutput, UploadPartInput,
        UploadPartOutput,
    },
};
use tracing::instrument;

use crate::backend::{Backend, BackendError, ReclaimOutcome};
use crate::storage::{MetadataStore, StoreError};

mod buckets;
// Visible crate-wide so the admin endpoints can assert their reserved path
// prefix against the real validator rather than a copy of the rule.
pub(crate) mod helpers;
mod multipart;
mod objects;
mod repo;
mod types;

#[allow(missing_debug_implementations)]
/// S3 gateway service.
pub struct TeleS3<B: Backend> {
    pub(crate) backend: B,
    pub(crate) repo: repo::Repository,
    pending_blob_cleanup: Arc<AtomicU64>,
}

/// Age a blob must reach before the start-up reconciler may consider its row garbage. Long enough that a write still in flight can never be undone.
const ORPHAN_BLOB_MIN_AGE: chrono::Duration = chrono::Duration::hours(1);

/// Age an unconfirmed publish intent must reach before the reconciler may act on it. Long enough that a write still in flight can never be undone.
///
/// This constant is its own value. It equals [`ORPHAN_BLOB_MIN_AGE`] but stays separate from it. The two passes guard different risks: an unreferenced row versus an unconfirmed publish. Tying one constant to the other would make tuning either one silently retune the other.
const PUBLISH_INTENT_MIN_AGE: chrono::Duration = chrono::Duration::hours(1);

/// Publish intents examined per reconciliation pass.
///
/// Every pass here has a bound. This bound fixes the number of Telegram lookups a start-up can trigger. The number does not grow with the count of writes that lost their answers.
const PUBLISH_INTENT_SWEEP_BATCH: u64 = 128;

/// What a publish intent's row must become once a reclaim attempt is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntentDisposition {
    /// The publish reached a settled state. There was nothing, or what there was went away. The row served its purpose. The code may drop the row.
    Clear,
    /// The publish did not settle. The row stays pending. A later pass retries it.
    KeepPending,
}

/// Whether an intent recorded at `created_at` is old enough to act on at `now`.
///
/// This function is pure. It is the single definition of the rule. The store range that selects candidates and this function must agree. This text states the boundary here once. The code documents the range as applying it.
///
/// The check uses strictly older, matching [`ORPHAN_BLOB_MIN_AGE`]'s own rule. The code does not sweep an intent exactly at the threshold.
fn publish_intent_is_due(
    created_at: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    created_at + PUBLISH_INTENT_MIN_AGE < now
}

/// What one reclaim attempt means for the intent row.
///
/// The code keeps this decision pure and separate from I/O. Tests run it without a Telegram session.
///
/// A backend error maps to [`IntentDisposition::KeepPending`]. It gets the same treatment as [`ReclaimOutcome::ReclaimFailed`]. An unanswered reclaim is an unknown publish. Only a later pass can resolve the unknown. Clearing the row because the check failed would destroy the only record of an object that may exist. That is the exact failure this table exists to prevent.
fn intent_disposition(outcome: &Result<ReclaimOutcome, BackendError>) -> IntentDisposition {
    match outcome {
        Ok(ReclaimOutcome::NothingPublished | ReclaimOutcome::Reclaimed) => {
            IntentDisposition::Clear
        }
        Ok(ReclaimOutcome::ReclaimFailed | ReclaimOutcome::LookupIncomplete) | Err(_) => {
            IntentDisposition::KeepPending
        }
    }
}

impl<B: Backend> TeleS3<B> {
    /// Initialize the S3 service with a backend and store.
    ///
    /// # Errors
    ///
    /// Returns an error when the repository cannot open the store or cannot
    /// create its schema. The error is fatal. The service is not created.
    #[instrument(skip(backend, store), level = "debug", err)]
    pub async fn init(backend: B, store: MetadataStore) -> Result<Self, StoreError> {
        let repo = repo::Repository::init(store).await?;

        Ok(Self {
            backend,
            repo,
            pending_blob_cleanup: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Return true when a backend delete left pending blob cleanup.
    fn has_pending_blob_cleanup(&self) -> bool {
        self.pending_blob_cleanup.load(Ordering::SeqCst) != 0
    }

    /// Mark pending blob cleanup after a failure.
    fn mark_blob_cleanup_pending(&self) {
        self.pending_blob_cleanup.fetch_add(1, Ordering::SeqCst);
    }

    /// Release metadata references and delete zero-count backend blobs.
    ///
    /// Backend delete failures do not fail this call. The function logs each
    /// failure and keeps the row for a later cleanup.
    async fn release_blobs(&self, ids: Vec<String>) -> S3Result<()> {
        let _failed = self.release_blobs_reporting(ids).await?;

        Ok(())
    }

    /// Release metadata references and delete zero-count backend blobs.
    ///
    /// The backend delete runs before the row delete. An id whose backend
    /// delete fails keeps its row and returns in the failed list. Refcount
    /// bookkeeping failures propagate. The claim is atomic, so an acquire
    /// cannot race the backend delete.
    async fn release_blobs_reporting(&self, ids: Vec<String>) -> S3Result<Vec<String>> {
        let released = self.repo.release_blob_refs(&ids).await?;

        // Candidates are the ids this call released, plus any ids that were
        // already at a zero refcount (e.g. a previous backend delete that
        // failed and left the row behind) so a retry can finish the cleanup.
        let mut candidates: Vec<String> = released.clone();
        let candidate_set: std::collections::HashSet<String> = released.iter().cloned().collect();
        let to_check: Vec<String> = ids
            .iter()
            .filter(|id| !candidate_set.contains(*id))
            .cloned()
            .collect();
        let counts = match self.repo.blob_ref_counts(&to_check).await {
            Ok(counts) => counts,
            Err(err) => {
                self.mark_blob_cleanup_pending();
                return Err(err);
            }
        };
        for id in &to_check {
            if counts.get(id).copied().unwrap_or(0) <= 0 {
                candidates.push(id.clone());
            }
        }

        match self.cleanup_claimed_blob_rows(candidates).await {
            Ok(failed) => Ok(failed),
            Err(err) => {
                self.mark_blob_cleanup_pending();
                Err(err)
            }
        }
    }

    /// Release and clean up blobs for a committed mutation.
    ///
    /// A cleanup failure does not fail the committed request. The function
    /// logs the error and marks pending blob cleanup for a later pass.
    async fn release_committed_blobs(&self, ids: Vec<String>, operation: &'static str) {
        if ids.is_empty() {
            return;
        }
        if let Err(err) = self.release_blobs(ids).await {
            self.mark_blob_cleanup_pending();
            tracing::warn!(
                operation = operation,
                error.type = "blob_cleanup",
                error.message = %err,
                "post-commit blob cleanup failed. The reconciler will retry it"
            );
        }
    }

    /// Clean up already-released blobs for a committed mutation.
    ///
    /// A cleanup failure does not fail the committed request. The function
    /// logs the error and marks pending blob cleanup for a later pass.
    async fn cleanup_committed_blobs(&self, ids: Vec<String>, operation: &'static str) {
        if ids.is_empty() {
            return;
        }
        if let Err(err) = self.cleanup_released_blobs(ids).await {
            self.mark_blob_cleanup_pending();
            tracing::warn!(
                operation = operation,
                error.type = "blob_cleanup",
                error.message = %err,
                "post-commit blob cleanup failed. The reconciler will retry it"
            );
        }
    }

    /// Clean up blobs that a metadata transaction already decremented to zero.
    ///
    /// This path never decrements a reference. An id that is positive again is
    /// left untouched.
    async fn cleanup_released_blobs(&self, ids: Vec<String>) -> S3Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let counts = match self.repo.blob_ref_counts(&ids).await {
            Ok(counts) => counts,
            Err(err) => {
                self.mark_blob_cleanup_pending();
                return Err(err);
            }
        };
        let candidates: Vec<String> = ids
            .into_iter()
            .filter(|id| counts.get(id).copied().unwrap_or(0) <= 0)
            .collect();

        match self.cleanup_claimed_blob_rows(candidates).await {
            Ok(_failed) => Ok(()),
            Err(err) => {
                self.mark_blob_cleanup_pending();
                Err(err)
            }
        }
    }

    /// Claim and delete rows whose reference count is zero.
    async fn cleanup_claimed_blob_rows(&self, candidates: Vec<String>) -> S3Result<Vec<String>> {
        const BACKEND_DELETE_BATCH: usize = 8;

        // Claiming the zero rows replaces the old count re-check. The claim
        // and the acquire guard are atomic, so a re-acquired blob is never
        // handed to the backend delete.
        let claimed = self.repo.claim_released_blob_rows(&candidates).await?;

        if claimed.is_empty() {
            return Ok(Vec::new());
        }

        let mut deleted: Vec<String> = Vec::with_capacity(claimed.len());
        let mut failed: Vec<String> = Vec::with_capacity(claimed.len());
        for chunk in claimed.chunks(BACKEND_DELETE_BATCH) {
            let results =
                futures::future::join_all(chunk.iter().map(|id| self.backend.delete(id.clone())))
                    .await;
            for (id, result) in chunk.iter().zip(results) {
                match result {
                    Ok(()) => deleted.push(id.clone()),
                    Err(err) => {
                        tracing::warn!(blob_id = %id, error.type = "backend_delete", error.message = ?err, "backend delete failed");
                        failed.push(id.clone());
                    }
                }
            }
        }

        if !failed.is_empty() {
            self.mark_blob_cleanup_pending();
        }

        let row_delete = self.repo.delete_released_blob_rows(&deleted).await;
        let restore = self.repo.restore_released_blob_rows(&failed).await;
        if row_delete.is_err() {
            self.mark_blob_cleanup_pending();
        }
        if restore.is_err() {
            self.mark_blob_cleanup_pending();
        }
        row_delete?;
        restore?;

        if !failed.is_empty() {
            tracing::warn!(
                retained = failed.len(),
                error.type = "retained_blob_rows",
                "blob rows kept after a failed backend delete. The start-up reconciler will retry them"
            );
        }

        Ok(failed)
    }

    /// Delete backend blobs that were written but never recorded in the metadata store. A publish rejected before its transaction leaves such blobs.
    ///
    /// The function returns true when every delete succeeded. A caller may clear a publish intent only then. A failed delete leaves bytes with no metadata row. The pending intent is the only record that can lead the reclaim pass back to them.
    ///
    /// The function is best-effort by construction. The code logs a failure. The request keeps its original error.
    async fn discard_backend_blobs(&self, ids: Vec<String>) -> bool {
        const BACKEND_DELETE_BATCH: usize = 8;

        let mut all_deleted = true;
        for chunk in ids.chunks(BACKEND_DELETE_BATCH) {
            let results =
                futures::future::join_all(chunk.iter().map(|id| self.backend.delete(id.clone())))
                    .await;
            for (id, result) in chunk.iter().zip(results) {
                if let Err(err) = result {
                    all_deleted = false;
                    tracing::warn!(
                        blob_id = %id,
                        error.type = "backend_delete",
                        error.message = ?err,
                        "failed to delete a backend blob that was never registered"
                    );
                }
            }
        }

        all_deleted
    }

    /// Delete orphan backend blobs, then delete their metadata rows.
    ///
    /// Run this once at start-up, before the service accepts traffic. The
    /// pass is bounded. It processes at most one candidate cap per pass. When
    /// more candidates remain, the pass marks pending cleanup so a later pass
    /// continues. The pass does not change publish intents.
    ///
    /// If a backend delete fails, the code restores the row. The row stays
    /// available for a later pass. Only confirmed deletes drop rows. The pass
    /// returns an error when any backend delete fails.
    ///
    /// The code claims each selected row for deletion before the backend
    /// delete. A concurrent acquire rejects claimed rows. Runtime calls do not
    /// recover rows that another delete process already claimed.
    ///
    /// # Errors
    ///
    /// Returns an error when a metadata store read or write fails.
    /// Returns an error when a backend delete fails.
    /// The failure is not fatal. The caller logs the error and continues start-up.
    pub async fn reconcile_orphan_blobs(&self) -> S3Result<usize> {
        self.reconcile_orphan_blobs_with_recovery(false).await
    }

    /// Delete orphan backend blobs at start-up and recover stale claims.
    ///
    /// This pass also recovers old rows left at the deletion claim sentinel by
    /// an interrupted start-up delete. Use it only during start-up.
    ///
    /// # Errors
    ///
    /// Returns an error when a metadata store read or write fails.
    /// Returns an error when a backend delete fails.
    pub async fn reconcile_orphan_blobs_at_startup(&self) -> S3Result<usize> {
        self.reconcile_orphan_blobs_with_recovery(true).await
    }

    async fn reconcile_orphan_blobs_with_recovery(&self, recover_stale: bool) -> S3Result<usize> {
        let observed_generation = self.pending_blob_cleanup.load(Ordering::SeqCst);

        // Anything younger than this may still belong to a write that has
        // not finished publishing.
        let older_than = chrono::Local::now().to_utc() - ORPHAN_BLOB_MIN_AGE;

        let (ids, remaining) = self
            .repo
            .claim_orphan_blob_rows(older_than, recover_stale)
            .await?;
        self.reconcile_orphan_blob_ids(ids, remaining, older_than, observed_generation)
            .await
    }

    /// Reconcile one candidate set against the generation seen at start.
    async fn reconcile_orphan_blob_ids(
        &self,
        ids: Vec<String>,
        remaining: bool,
        older_than: chrono::DateTime<chrono::Utc>,
        observed_generation: u64,
    ) -> S3Result<usize> {
        const BACKEND_DELETE_BATCH: usize = 8;

        let mut deleted: Vec<String> = Vec::with_capacity(ids.len());
        let mut failed: Vec<String> = Vec::new();

        for chunk in ids.chunks(BACKEND_DELETE_BATCH) {
            let results =
                futures::future::join_all(chunk.iter().map(|id| self.backend.delete(id.clone())))
                    .await;
            for (id, result) in chunk.iter().zip(results) {
                match result {
                    Ok(()) => deleted.push(id.clone()),
                    Err(err) => {
                        self.mark_blob_cleanup_pending();
                        tracing::warn!(
                            blob_id = %id,
                            error.type = "backend_delete",
                            error.message = ?err,
                            "backend delete failed for an orphan blob"
                        );
                        failed.push(id.clone());
                    }
                }
            }
        }

        let restore = self.repo.restore_released_blob_rows(&failed).await;
        let delete_rows = self
            .repo
            .delete_orphan_blob_rows(&deleted, older_than)
            .await;
        if restore.is_err() {
            self.mark_blob_cleanup_pending();
        }
        if delete_rows.is_err() {
            self.mark_blob_cleanup_pending();
        }
        restore?;
        delete_rows?;

        if !failed.is_empty() {
            return Err(S3Error::internal_error(std::io::Error::other(
                "backend delete failed for orphan blob rows",
            )));
        }
        if remaining {
            self.mark_blob_cleanup_pending();
            return Ok(deleted.len());
        }
        let _ = self.pending_blob_cleanup.compare_exchange(
            observed_generation,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );

        Ok(deleted.len())
    }

    /// Reclaim publishes that were never confirmed. Clear the intents that recorded them.
    ///
    /// A pending intent means a publish may or may not have produced a real message holding uploaded bytes. When it did, no key came back. No blob row references those bytes. [`Self::reconcile_orphan_blobs`] cannot reach them. This pass asks the backend what it published under the identifier the intent recorded. It deletes the result if anything is there.
    ///
    /// # Independent of the orphan-blob pass
    ///
    /// The two passes are independent. Either may be skipped.
    ///
    /// - They scan different tables: publish intents versus blob rows. They repair different leak classes: bytes nobody can name versus rows nobody references.
    /// - Neither reads the other's state. Neither blocks the other. Running one does not require the other to have run.
    /// - They run independently at start-up. Each keeps its own age threshold and its own bounds. The code logs a failure in one. It does not stop the other.
    ///
    /// Both stay bounded, batched, and never fatal.
    ///
    /// The pass has a bound on every axis. The code examines at most `PUBLISH_INTENT_SWEEP_BATCH` intents. Each costs the backend one bounded lookup. No transaction spans the pass. Every statement is its own short implicit transaction. The pass never blocks writers for the length of a sweep. An intent clears only when `IntentDisposition::Clear` says its publish is settled. A `ReclaimFailed` or an unanswered reclaim leaves the row pending. The next pass tries again.
    ///
    /// The function returns the number of intents cleared. The code logs a backend failure on one intent. The pass continues. One unreachable publish must not strand every other intent behind it.
    ///
    /// # Errors
    ///
    /// Returns an error when the metadata store cannot read pending intents.
    /// Returns an error when the metadata store cannot clear intents.
    /// These failures are not fatal. The caller logs the error and continues start-up.
    ///
    /// A backend reclaim failure does not return an error.
    /// The code logs the failure. The intent stays pending for the next pass.
    /// An unconfirmed publish also leaves its intent pending.
    pub async fn reconcile_publish_intents(&self) -> S3Result<usize> {
        const RECONCILE_BATCH: usize = 4;

        let now = chrono::Local::now().to_utc();
        // Anything younger than this may belong to a write that has not
        // finished publishing.
        let older_than = now - PUBLISH_INTENT_MIN_AGE;

        let candidates = self
            .repo
            .pending_publish_intents(older_than, PUBLISH_INTENT_SWEEP_BATCH)
            .await?;

        let mut cleared: Vec<String> = Vec::new();
        let mut retried: Vec<String> = Vec::new();

        for chunk in candidates.chunks(RECONCILE_BATCH) {
            let futs: Vec<_> = chunk
                .iter()
                .map(|intent| {
                    let intent = intent.clone();
                    let backend = &self.backend;
                    async move {
                        if !publish_intent_is_due(intent.created_at, now) {
                            return (None, None);
                        }
                        let outcome = backend.reclaim_publish(intent.publish_id.clone()).await;
                        match intent_disposition(&outcome) {
                            IntentDisposition::Clear => (Some(intent.publish_id.clone()), None),
                            IntentDisposition::KeepPending => {
                                match &outcome {
                                    Ok(ReclaimOutcome::ReclaimFailed) => tracing::warn!(
                                        publish_id = %intent.publish_id,
                                        error.type = "reclaim_publish",
                                        "an unconfirmed publish could not be deleted; its intent stays pending"
                                    ),
                                    Ok(ReclaimOutcome::LookupIncomplete) => tracing::warn!(
                                        publish_id = %intent.publish_id,
                                        error.type = "reclaim_publish",
                                        "history lookup incomplete; its intent stays pending"
                                    ),
                                    Err(err) => tracing::warn!(
                                        publish_id = %intent.publish_id,
                                        error.type = "reclaim_publish",
                                        error.message = ?err,
                                        "could not reclaim an unconfirmed publish; its intent stays pending"
                                    ),
                                    Ok(other) => tracing::warn!(
                                        publish_id = %intent.publish_id,
                                        outcome = ?other,
                                        error.type = "unrecognised_reclaim_outcome",
                                        "unrecognised reclaim outcome; its intent stays pending"
                                    ),
                                }
                                (None, Some(intent.publish_id.clone()))
                            }
                        }
                    }
                })
                .collect();
            let results = futures::future::join_all(futs).await;
            for (cleared_id, retried_id) in results {
                if let Some(cleared_id) = cleared_id {
                    cleared.push(cleared_id);
                }
                if let Some(retried_id) = retried_id {
                    retried.push(retried_id);
                }
            }
        }

        self.repo
            .mark_publish_intents_attempted(&retried, now)
            .await?;
        self.repo.clear_publish_intents(&cleared).await?;

        Ok(cleared.len())
    }

    /// Fast-fail doomed conditional writes before expensive work or validation. The atomic re-check still happens at commit time in `publish_object_with_new_blob` and `cas_put_object`. This gate only avoids wasted effort. It gives preconditions correct precedence over other errors such as `InvalidPart`.
    async fn precondition_gate(
        &self,
        bucket: &str,
        key: &str,
        condition: &repo::PutCondition,
    ) -> S3Result<()> {
        if matches!(condition, repo::PutCondition::None) {
            return Ok(());
        }

        // One latest-row read carries both the existence flag and the etag.
        let current_etag: Option<String> = match self.repo.get_object(bucket, key).await {
            Ok(model) => model.etag,
            Err(err) if *err.code() == s3s::S3ErrorCode::NoSuchKey => None,
            Err(err) => return Err(err),
        };

        match condition {
            repo::PutCondition::IfMatch(expected) => match &current_etag {
                None => return Err(S3Error::new(s3s::S3ErrorCode::NoSuchKey)),
                Some(current) if current != expected => {
                    return Err(S3Error::new(s3s::S3ErrorCode::PreconditionFailed));
                }
                _ => {}
            },
            repo::PutCondition::IfMatchAny => {
                if current_etag.is_none() {
                    return Err(S3Error::new(s3s::S3ErrorCode::NoSuchKey));
                }
            }
            repo::PutCondition::IfNoneMatchAny => {
                if current_etag.is_some() {
                    return Err(S3Error::new(s3s::S3ErrorCode::PreconditionFailed));
                }
            }
            repo::PutCondition::IfNoneMatch(expected) => {
                if current_etag.as_deref() == Some(expected.as_str()) {
                    return Err(S3Error::new(s3s::S3ErrorCode::PreconditionFailed));
                }
            }
            repo::PutCondition::None => {}
        }

        Ok(())
    }
}

impl From<BackendError> for S3Error {
    fn from(err: BackendError) -> Self {
        // Split by what the client can *act on*, because the message goes
        // into the response body verbatim: anything a caller can provoke is
        // disclosed, however useful it reads in a log. Matched by reference
        // so the `Display` render of the one variant whose message is
        // client-facing is reused verbatim instead of being re-formatted
        // here — one condition must have exactly one message.
        match &err {
            // Rate limiting is transient; surfacing SlowDown (503) lets AWS
            // SDK clients retry automatically instead of treating it as a
            // hard failure.
            BackendError::SlowDown => S3Error::new(s3s::S3ErrorCode::SlowDown),
            // The only message worth sending: two numbers the client can
            // shrink its next request to fit.
            BackendError::ExceedLimitSize { .. } => {
                S3Error::with_message(s3s::S3ErrorCode::EntityTooLarge, err.to_string())
            }
            BackendError::OutOfRange => S3Error::new(s3s::S3ErrorCode::InvalidRange),
            // A poisoned lock and a violated invariant describe this
            // process, not the request: the names are an inventory of the
            // backend's internals for anyone who can provoke a fault. They
            // still map to `InternalError` — retrying cannot help — but only
            // as the error's `source`, which the handler's
            // `#[instrument(err)]` renders into the log. `Backend` is a
            // public extension surface, so this stays a catch-all and a
            // future or third-party variant lands here too: an
            // unrecognised fault is opaque to the client by default.
            _ => S3Error::internal_error(err),
        }
    }
}

#[async_trait::async_trait]
impl<B: Backend> S3 for TeleS3<B> {
    async fn create_bucket(
        &self,
        req: S3Request<CreateBucketInput>,
    ) -> S3Result<S3Response<CreateBucketOutput>> {
        self.create_bucket_inner(req).await
    }

    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        self.get_bucket_location_inner(req).await
    }

    async fn list_buckets(
        &self,
        req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        self.list_buckets_inner(req).await
    }

    async fn delete_bucket(
        &self,
        req: S3Request<DeleteBucketInput>,
    ) -> S3Result<S3Response<DeleteBucketOutput>> {
        self.delete_bucket_inner(req).await
    }

    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        self.head_bucket_inner(req).await
    }

    async fn put_object(
        &self,
        req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        self.put_object_inner(req).await
    }

    async fn copy_object(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        self.copy_object_inner(req).await
    }

    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        self.create_multipart_upload_inner(req).await
    }

    async fn upload_part(
        &self,
        req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        self.upload_part_inner(req).await
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        self.complete_multipart_upload_inner(req).await
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        self.abort_multipart_upload_inner(req).await
    }

    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        self.get_object_inner(req).await
    }

    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        self.head_object_inner(req).await
    }

    async fn delete_object(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        self.delete_object_inner(req).await
    }

    async fn delete_objects(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        self.delete_objects_inner(req).await
    }

    async fn list_objects(
        &self,
        req: S3Request<ListObjectsInput>,
    ) -> S3Result<S3Response<ListObjectsOutput>> {
        self.list_objects_inner(req).await
    }

    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        self.list_objects_v2_inner(req).await
    }

    async fn list_parts(
        &self,
        req: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        self.list_parts_inner(req).await
    }

    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        self.list_multipart_uploads_inner(req).await
    }

    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        self.upload_part_copy_inner(req).await
    }

    async fn get_bucket_acl(
        &self,
        req: S3Request<GetBucketAclInput>,
    ) -> S3Result<S3Response<GetBucketAclOutput>> {
        self.get_bucket_acl_inner(req).await
    }

    async fn put_bucket_acl(
        &self,
        req: S3Request<PutBucketAclInput>,
    ) -> S3Result<S3Response<PutBucketAclOutput>> {
        self.put_bucket_acl_inner(req).await
    }

    async fn get_object_acl(
        &self,
        req: S3Request<GetObjectAclInput>,
    ) -> S3Result<S3Response<GetObjectAclOutput>> {
        self.get_object_acl_inner(req).await
    }

    async fn put_object_acl(
        &self,
        req: S3Request<PutObjectAclInput>,
    ) -> S3Result<S3Response<PutObjectAclOutput>> {
        self.put_object_acl_inner(req).await
    }

    async fn get_object_tagging(
        &self,
        req: S3Request<GetObjectTaggingInput>,
    ) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        self.get_object_tagging_inner(req).await
    }

    async fn put_object_tagging(
        &self,
        req: S3Request<PutObjectTaggingInput>,
    ) -> S3Result<S3Response<PutObjectTaggingOutput>> {
        self.put_object_tagging_inner(req).await
    }

    async fn delete_object_tagging(
        &self,
        req: S3Request<DeleteObjectTaggingInput>,
    ) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
        self.delete_object_tagging_inner(req).await
    }

    async fn get_bucket_versioning(
        &self,
        req: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        self.get_bucket_versioning_inner(req).await
    }

    async fn put_bucket_versioning(
        &self,
        req: S3Request<PutBucketVersioningInput>,
    ) -> S3Result<S3Response<PutBucketVersioningOutput>> {
        self.put_bucket_versioning_inner(req).await
    }

    async fn list_object_versions(
        &self,
        req: S3Request<ListObjectVersionsInput>,
    ) -> S3Result<S3Response<ListObjectVersionsOutput>> {
        self.list_object_versions_inner(req).await
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::backend::{BoxedAsyncReader, Memory, ReadOutcome};
    use crate::storage::{BlobRow, MetadataStore, PublishIntentRow};

    /// A backend whose deletes can fail on demand. The test observes release ordering.
    struct FlakyDelete {
        inner: Memory<8, 8>,
        fail_delete: AtomicBool,
    }

    impl FlakyDelete {
        fn new(fail_delete: bool) -> Self {
            Self {
                inner: Memory::default(),
                fail_delete: AtomicBool::new(fail_delete),
            }
        }

        fn fail_deletes(&self, fail: bool) {
            self.fail_delete.store(fail, Ordering::SeqCst);
        }
    }

    /// A backend whose delete pauses until the test lets it finish. The test observes the delete claim while it is in flight.
    struct PausedDelete {
        inner: Memory<8, 8>,
        started: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    impl PausedDelete {
        fn new() -> Self {
            Self {
                inner: Memory::default(),
                started: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
            }
        }
    }

    /// A backend whose answer to `reclaim_publish` the test dictates. Every arm of the sweep's decision becomes reachable without a Telegram session.
    struct ScriptedReclaim {
        inner: Memory<8, 8>,
        /// What the next reclaim answers. `None` means the call fails.
        outcome: std::sync::Mutex<Option<Result<ReclaimOutcome, BackendError>>>,
        /// Publish ids this backend was asked about, in order.
        asked: std::sync::Mutex<Vec<String>>,
        /// Publish ids with this prefix answer `ReclaimFailed`.
        stuck_prefix: std::sync::Mutex<Option<String>>,
    }

    impl ScriptedReclaim {
        fn answering(outcome: Result<ReclaimOutcome, BackendError>) -> Self {
            Self {
                inner: Memory::default(),
                outcome: std::sync::Mutex::new(Some(outcome)),
                asked: std::sync::Mutex::new(Vec::new()),
                stuck_prefix: std::sync::Mutex::new(None),
            }
        }

        fn fail_ids_starting_with(&self, prefix: &str) {
            *self.stuck_prefix.lock().expect("stuck prefix") = Some(prefix.to_string());
        }

        fn asked_about(&self) -> Vec<String> {
            self.asked.lock().expect("asked log").clone()
        }
    }

    #[async_trait::async_trait]
    impl Backend for ScriptedReclaim {
        async fn write(
            &self,
            publish_id: String,
            size: u64,
            reader: BoxedAsyncReader,
        ) -> Result<String, BackendError> {
            self.inner.write(publish_id, size, reader).await
        }

        async fn read(
            &self,
            key: String,
            offset: u64,
            limit: Option<u64>,
        ) -> Result<ReadOutcome, BackendError> {
            self.inner.read(key, offset, limit).await
        }

        async fn delete(&self, key: String) -> Result<(), BackendError> {
            self.inner.delete(key).await
        }

        async fn reclaim_publish(
            &self,
            publish_id: String,
        ) -> Result<ReclaimOutcome, BackendError> {
            self.asked
                .lock()
                .expect("asked log")
                .push(publish_id.clone());
            if self
                .stuck_prefix
                .lock()
                .expect("stuck prefix")
                .as_deref()
                .is_some_and(|prefix| publish_id.starts_with(prefix))
            {
                return Ok(ReclaimOutcome::ReclaimFailed);
            }

            self.outcome
                .lock()
                .expect("scripted outcome")
                .take()
                .unwrap_or(Ok(ReclaimOutcome::NothingPublished))
        }
    }

    #[async_trait::async_trait]
    impl Backend for FlakyDelete {
        async fn write(
            &self,
            publish_id: String,
            size: u64,
            reader: BoxedAsyncReader,
        ) -> Result<String, BackendError> {
            self.inner.write(publish_id, size, reader).await
        }

        async fn read(
            &self,
            key: String,
            offset: u64,
            limit: Option<u64>,
        ) -> Result<ReadOutcome, BackendError> {
            self.inner.read(key, offset, limit).await
        }

        async fn delete(&self, key: String) -> Result<(), BackendError> {
            if self.fail_delete.load(Ordering::SeqCst) {
                return Err(BackendError::Other("delete refused".into()));
            }
            self.inner.delete(key).await
        }

        async fn reclaim_publish(
            &self,
            publish_id: String,
        ) -> Result<ReclaimOutcome, BackendError> {
            self.inner.reclaim_publish(publish_id).await
        }
    }

    #[async_trait::async_trait]
    impl Backend for PausedDelete {
        async fn write(
            &self,
            publish_id: String,
            size: u64,
            reader: BoxedAsyncReader,
        ) -> Result<String, BackendError> {
            self.inner.write(publish_id, size, reader).await
        }

        async fn read(
            &self,
            key: String,
            offset: u64,
            limit: Option<u64>,
        ) -> Result<ReadOutcome, BackendError> {
            self.inner.read(key, offset, limit).await
        }

        async fn delete(&self, key: String) -> Result<(), BackendError> {
            self.started.notify_one();
            self.resume.notified().await;
            self.inner.delete(key).await
        }

        async fn reclaim_publish(
            &self,
            publish_id: String,
        ) -> Result<ReclaimOutcome, BackendError> {
            self.inner.reclaim_publish(publish_id).await
        }
    }

    async fn service(fail_delete: bool) -> TeleS3<FlakyDelete> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(FlakyDelete::new(fail_delete), store)
            .await
            .expect("init")
    }

    async fn paused_service() -> TeleS3<PausedDelete> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(PausedDelete::new(), store)
            .await
            .expect("init")
    }

    /// A service over a scripted backend, so every reclaim arm is reachable.
    async fn scripted(outcome: Result<ReclaimOutcome, BackendError>) -> TeleS3<ScriptedReclaim> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(ScriptedReclaim::answering(outcome), store)
            .await
            .expect("init")
    }

    /// Record an intent `age` old, directly. The age under test is the one in the row. The clock does not produce it.
    async fn record_intent_aged<B: Backend>(
        svc: &TeleS3<B>,
        publish_id: &str,
        age: chrono::Duration,
    ) {
        let created_at = chrono::Local::now().to_utc() - age;

        svc.repo
            .redb_store()
            .seed_publish_intent(&PublishIntentRow {
                publish_id: publish_id.to_string(),
                bucket_id: "b".into(),
                object_id: "k".into(),
                size: 1,
                blob_id: None,
                created_at,
                last_attempt_at: None,
                resolved_at: None,
            });
    }

    async fn pending_intents<B: Backend>(svc: &TeleS3<B>) -> Vec<String> {
        let mut ids: Vec<String> = svc
            .repo
            .redb_store()
            .all_publish_intents()
            .into_iter()
            .map(|row| row.publish_id)
            .collect();
        ids.sort_unstable();

        ids
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn an_intent_younger_than_the_threshold_is_not_due() {
        let now = chrono::Local::now().to_utc();

        // A write that may still be in flight must never be swept: acting on
        // it would go looking for a publish that has not happened yet.
        assert!(
            !publish_intent_is_due(now - chrono::Duration::minutes(30), now),
            "a half-hour-old intent is inside the threshold"
        );
        assert!(
            !publish_intent_is_due(now, now),
            "an intent recorded just now is inside the threshold"
        );
        assert!(
            publish_intent_is_due(now - chrono::Duration::hours(2), now),
            "an intent older than the threshold is due"
        );
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn a_settled_publish_clears_its_intent_and_an_unsettled_one_keeps_it() {
        // The load-bearing mapping of the scope. Only the two settled answers
        // may drop the row; every other case must leave it pending, because a
        // pending row is the only record an object that may exist can be
        // found by.
        for outcome in [ReclaimOutcome::NothingPublished, ReclaimOutcome::Reclaimed] {
            assert_eq!(
                intent_disposition(&Ok(outcome)),
                IntentDisposition::Clear,
                "{outcome:?} settles the publish"
            );
        }

        assert_eq!(
            intent_disposition(&Ok(ReclaimOutcome::ReclaimFailed)),
            IntentDisposition::KeepPending,
            "a publish that is still there must be retried, not forgotten"
        );
        assert_eq!(
            intent_disposition(&Ok(ReclaimOutcome::LookupIncomplete)),
            IntentDisposition::KeepPending,
            "an incomplete lookup does not prove the publish is absent"
        );

        assert_eq!(
            intent_disposition(&Err(BackendError::Other("telegram said no".into()))),
            IntentDisposition::KeepPending,
            "a lookup that failed is an unknown publish, never an absent one"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_pending_but_young_intent_is_not_swept() {
        let svc = scripted(Ok(ReclaimOutcome::Reclaimed)).await;
        record_intent_aged(&svc, "young", chrono::Duration::minutes(5)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        assert_eq!(
            pending_intents(&svc).await,
            ["young"],
            "an intent that may still be in flight must be left alone"
        );
        assert!(
            svc.backend.asked_about().is_empty(),
            "the backend must not even be asked about an intent inside the threshold"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_nothing_published_intent_is_cleared() {
        let svc = scripted(Ok(ReclaimOutcome::NothingPublished)).await;
        record_intent_aged(&svc, "gone", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 1);
        assert_eq!(pending_intents(&svc).await, [] as [std::string::String; 0]);
        assert_eq!(svc.backend.asked_about(), ["gone"]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_reclaimed_intent_is_cleared() {
        let svc = scripted(Ok(ReclaimOutcome::Reclaimed)).await;
        record_intent_aged(&svc, "deleted", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 1);
        assert_eq!(pending_intents(&svc).await, [] as [std::string::String; 0]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn an_indelible_publish_keeps_its_intent_pending_for_a_later_pass() {
        // The assertion the whole scope turns on: a message that was found
        // but not deleted leaves the row pending, so a later pass retries it.
        let svc = scripted(Ok(ReclaimOutcome::ReclaimFailed)).await;
        record_intent_aged(&svc, "stuck", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        assert_eq!(
            pending_intents(&svc).await,
            ["stuck"],
            "an object that may still exist must keep the only record of it"
        );

        // And the next pass does try again.
        let svc = scripted(Ok(ReclaimOutcome::ReclaimFailed)).await;
        record_intent_aged(&svc, "stuck", chrono::Duration::hours(2)).await;
        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        assert_eq!(svc.backend.asked_about(), ["stuck"]);
        assert_eq!(pending_intents(&svc).await, ["stuck"]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_failed_reclaim_keeps_its_intent_pending() {
        // An unanswered lookup is an unknown publish. Clearing the row here
        // would erase the only record of bytes that may be sitting in the
        // chat, which is the exact failure the table exists to prevent.
        let svc = scripted(Err(BackendError::Other("telegram unreachable".into()))).await;
        record_intent_aged(&svc, "unknown", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        assert_eq!(pending_intents(&svc).await, ["unknown"]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn an_incomplete_lookup_keeps_its_intent_pending_and_records_the_attempt() {
        let svc = scripted(Ok(ReclaimOutcome::LookupIncomplete)).await;
        record_intent_aged(&svc, "aged-out", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        let rows = svc.repo.redb_store().all_publish_intents();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].resolved_at.is_none());
        assert!(
            rows[0].last_attempt_at.is_some(),
            "a retried intent must record its attempt time"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn stuck_old_intents_do_not_starve_newer_ones() {
        let svc = scripted(Ok(ReclaimOutcome::NothingPublished)).await;
        svc.backend.fail_ids_starting_with("a-stuck-");
        for i in 0..PUBLISH_INTENT_SWEEP_BATCH {
            record_intent_aged(&svc, &format!("a-stuck-{i:04}"), chrono::Duration::hours(3)).await;
        }
        record_intent_aged(&svc, "z-new", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_publish_intents().await.expect("pass one"), 0);
        assert_eq!(
            svc.backend.asked_about().len(),
            PUBLISH_INTENT_SWEEP_BATCH as usize,
            "the first pass examines one bounded batch of old stuck intents"
        );

        assert_eq!(svc.reconcile_publish_intents().await.expect("pass two"), 1);
        let asked = svc.backend.asked_about();
        assert_eq!(
            asked.len(),
            (PUBLISH_INTENT_SWEEP_BATCH * 2) as usize,
            "each pass examines one bounded batch"
        );
        assert!(
            asked[PUBLISH_INTENT_SWEEP_BATCH as usize..]
                .iter()
                .any(|id| id == "z-new"),
            "the second pass must include the never-attempted intent"
        );
        assert_eq!(
            pending_intents(&svc).await.len(),
            PUBLISH_INTENT_SWEEP_BATCH as usize
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn the_sweep_is_bounded_to_one_batch_of_intents() {
        let svc = scripted(Ok(ReclaimOutcome::Reclaimed)).await;
        for i in 0..PUBLISH_INTENT_SWEEP_BATCH + 10 {
            record_intent_aged(&svc, &format!("id-{i:04}"), chrono::Duration::hours(2)).await;
        }

        assert_eq!(
            svc.reconcile_publish_intents().await.expect("sweep"),
            PUBLISH_INTENT_SWEEP_BATCH as usize,
            "one pass examines one batch, never the whole table"
        );
        assert_eq!(
            pending_intents(&svc).await.len(),
            10,
            "the remainder is left for the next pass"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_resolved_intent_is_never_swept() {
        let svc = scripted(Ok(ReclaimOutcome::Reclaimed)).await;
        record_intent_aged(&svc, "confirmed", chrono::Duration::hours(2)).await;
        svc.repo
            .resolve_publish_intent("confirmed", "key-1".into())
            .await
            .expect("resolve");

        assert_eq!(svc.reconcile_publish_intents().await.expect("sweep"), 0);
        assert_eq!(
            pending_intents(&svc).await,
            ["confirmed"],
            "a confirmed publish's row is the only record of the key it produced"
        );
        assert_eq!(svc.backend.asked_about(), [] as [std::string::String; 0]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn the_two_reconciliation_passes_are_independent() {
        // Each pass must be runnable without the other having run, and must
        // not disturb the other's rows.
        let svc = service(false).await;
        svc.repo
            .register_new_blob("b1".into(), 1)
            .await
            .expect("register");
        record_intent_aged(&svc, "unconfirmed", chrono::Duration::hours(2)).await;

        assert_eq!(svc.reconcile_orphan_blobs().await.expect("blob pass"), 0);
        assert_eq!(
            pending_intents(&svc).await,
            ["unconfirmed"],
            "the blob pass must not touch publish intents"
        );

        assert_eq!(
            svc.reconcile_publish_intents().await.expect("intent pass"),
            1
        );
        assert_eq!(
            blob_rows(&svc).await,
            [1],
            "the intent pass must not touch blob rows"
        );
    }

    async fn blob_rows<B: Backend>(svc: &TeleS3<B>) -> Vec<i64> {
        let mut rows: Vec<i64> = svc
            .repo
            .redb_store()
            .all_blobs()
            .into_iter()
            .map(|row| row.refs)
            .collect();
        rows.sort_unstable();
        rows
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn retryable_backend_failures_keep_their_transient_s3_codes() {
        let err: S3Error = BackendError::SlowDown.into();
        assert_eq!(*err.code(), s3s::S3ErrorCode::SlowDown);
        assert_eq!(
            err.status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );

        let err: S3Error = BackendError::OutOfRange.into();
        assert_eq!(*err.code(), s3s::S3ErrorCode::InvalidRange);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn size_limit_failure_keeps_entity_too_large_and_the_backend_message() {
        let message = BackendError::ExceedLimitSize {
            max: 10,
            actual: 20,
        }
        .to_string();

        let err: S3Error = BackendError::ExceedLimitSize {
            max: 10,
            actual: 20,
        }
        .into();
        assert_eq!(*err.code(), s3s::S3ErrorCode::EntityTooLarge);
        // The mapping reuses the `Display` render rather than re-formatting,
        // so the client sees exactly what the backend reported. Redaction
        // must not swallow this one: the numbers are what the client can act
        // on, so they are the whole point of the error.
        assert_eq!(err.message(), Some(message.as_str()));
        assert_eq!(err.message(), Some("Size 20 exceeds limit 10"));
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn permanent_backend_faults_are_internal_errors_that_name_nothing() {
        // The detail of a permanent fault is an inventory of this backend's
        // internals: anything that can reach the endpoint can provoke one and
        // read the names back. The message the client receives is the S3
        // code's own fixed text; the detail survives only as the error's
        // source, which the handler's `#[instrument(err)]` logs.
        let poisoned: S3Error = BackendError::PoisonedLock {
            lock: "flood_guard",
        }
        .into();
        assert_eq!(*poisoned.code(), s3s::S3ErrorCode::InternalError);
        assert_eq!(
            poisoned.message(),
            s3s::S3ErrorCode::InternalError.default_message()
        );
        assert!(
            !poisoned
                .message()
                .unwrap_or_default()
                .contains("flood_guard"),
            "the poisoned lock's name must not reach the client"
        );

        let invariant: S3Error = BackendError::InvariantViolation {
            detail: "a free chunk slot was no longer free",
        }
        .into();
        assert_eq!(*invariant.code(), s3s::S3ErrorCode::InternalError);
        assert_eq!(
            invariant.message(),
            poisoned.message(),
            "every internal-only fault answers with the same uninformative text"
        );
        assert!(
            !invariant
                .message()
                .unwrap_or_default()
                .contains("free chunk slot"),
            "the violated invariant must not reach the client"
        );
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn a_permanent_fault_keeps_its_detail_in_the_error_source() {
        // Redaction is only safe because the detail is not lost: this is
        // what an operator reads to tell a corrupt key from a dead lock.
        let poisoned: S3Error = BackendError::PoisonedLock {
            lock: "flood_guard",
        }
        .into();
        let detail = poisoned
            .source()
            .expect("the backend fault is kept as the error source")
            .to_string();
        assert!(detail.contains("flood_guard"), "logged detail: {detail}");

        let invariant: S3Error = BackendError::InvariantViolation {
            detail: "a free chunk slot was no longer free",
        }
        .into();
        let detail = invariant
            .source()
            .expect("the backend fault is kept as the error source")
            .to_string();
        assert!(
            detail.contains("free chunk slot"),
            "logged detail: {detail}"
        );
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn the_other_catch_all_is_generic_too() {
        // `Backend` is a public extension surface: a third-party backend's
        // `Other`, and any variant added later, must not become a message.
        let err: S3Error =
            BackendError::Other(std::io::Error::other("telegram said no").into()).into();
        assert_eq!(*err.code(), s3s::S3ErrorCode::InternalError);
        assert!(
            !err.message()
                .unwrap_or_default()
                .contains("telegram said no"),
            "an unrecognized backend failure must not reach the client: {:?}",
            err.message()
        );
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn wrapped_upstream_errors_still_carry_their_source_chain() {
        let err: S3Error =
            BackendError::Other(std::io::Error::other("telegram said no").into()).into();

        assert_eq!(*err.code(), s3s::S3ErrorCode::InternalError);
        let backend = err.source().expect("the backend error is the source");
        let upstream = backend
            .source()
            .expect("the wrapped upstream error is preserved");
        assert!(upstream.to_string().contains("telegram said no"));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn failed_backend_delete_keeps_the_blob_row() {
        let svc = service(true).await;
        svc.repo
            .register_new_blob("b1".into(), 1)
            .await
            .expect("register");

        svc.release_blobs(vec!["b1".to_string()])
            .await
            .expect("release stays best-effort for the caller");

        assert_eq!(
            blob_rows(&svc).await,
            [0],
            "a blob the backend would not delete must keep its bookkeeping \
             (and its zero refcount) instead of becoming invisible data"
        );

        // Once the backend accepts the delete the row is dropped.
        svc.backend.fail_deletes(false);
        svc.release_blobs(vec!["b1".to_string()])
            .await
            .expect("release again");

        assert!(
            blob_rows(&svc).await.is_empty(),
            "a confirmed delete must drop the row"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn post_release_cleanup_failure_marks_pending_and_retries() {
        let svc = service(false).await;
        svc.repo
            .register_new_blob("b0".into(), 1)
            .await
            .expect("register");
        svc.release_blobs_reporting(vec!["b0".to_string()])
            .await
            .expect("release succeeds");
        assert!(!svc.has_pending_blob_cleanup());
        assert!(blob_rows(&svc).await.is_empty());

        svc.repo
            .register_new_blob("b1".into(), 1)
            .await
            .expect("register");
        svc.repo
            .redb_store()
            .set_fault(crate::storage::Fault::BlobCleanup, true);
        let err = svc
            .release_blobs_reporting(vec!["b1".to_string()])
            .await
            .expect_err("cleanup claim failure must propagate");
        assert_eq!(*err.code(), s3s::S3ErrorCode::InternalError);
        assert!(svc.has_pending_blob_cleanup());
        assert_eq!(blob_rows(&svc).await, [0]);

        svc.repo
            .redb_store()
            .set_fault(crate::storage::Fault::BlobCleanup, false);
        assert_eq!(svc.reconcile_orphan_blobs().await.expect("reconcile"), 1);
        assert!(blob_rows(&svc).await.is_empty());
        assert!(!svc.has_pending_blob_cleanup());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn an_acquire_fails_while_the_delete_of_its_blob_is_in_flight() {
        let svc = std::sync::Arc::new(paused_service().await);
        svc.repo
            .register_new_blob("b1".into(), 1)
            .await
            .expect("register");

        let release = {
            let svc = svc.clone();
            tokio::spawn(async move { svc.release_blobs(vec!["b1".to_string()]).await })
        };

        // The delete is paused after the row was claimed.
        svc.backend.started.notified().await;

        let err = svc
            .repo
            .acquire_blob_refs(&[("b1".to_string(), 1)])
            .await
            .expect_err("a blob under deletion must not gain a reference");
        assert!(
            err.source()
                .expect("the acquire cause is kept")
                .to_string()
                .contains("claimed for deletion"),
            "the acquire must report the delete claim"
        );

        svc.backend.resume.notify_one();
        release
            .await
            .expect("join release task")
            .expect("release completes");

        assert!(
            blob_rows(&svc).await.is_empty(),
            "the confirmed delete must drop the row"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn reconcile_orphan_blobs_leaves_referenced_blobs_alone() {
        let svc = service(true).await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .register_new_blob("b1".into(), 1)
            .await
            .expect("register");

        // Published through the atomic path, so the row and the object row
        // agree on who owns the blob.
        svc.repo
            .publish_object_with_new_blob(
                "b2".into(),
                None,
                "b".into(),
                "k".into(),
                super::repo::ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: serde_json::json!({"item": [{"id": "b2", "offset": 0, "size": 1}]}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::repo::PutCondition::None,
            )
            .await
            .expect("publish");

        // Both rows are younger than the threshold, so the start-up pass has
        // nothing to do; it must not touch them either way.
        assert_eq!(svc.reconcile_orphan_blobs().await.expect("reconcile"), 0);
        assert_eq!(blob_rows(&svc).await, [1, 1]);
    }

    fn delete_object_req(bucket: &str, key: &str) -> S3Request<DeleteObjectInput> {
        S3Request {
            input: DeleteObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                ..Default::default()
            },
            method: http::Method::DELETE,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn delete_object_retries_pending_released_rows() {
        let svc = service(true).await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .publish_object_with_new_blob(
                "b1".into(),
                None,
                "b".into(),
                "k".into(),
                super::repo::ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: serde_json::json!({"item": [{"id": "b1", "offset": 0, "size": 1}]}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::repo::PutCondition::None,
            )
            .await
            .expect("publish");

        let err = svc
            .delete_object_inner(delete_object_req("b", "k"))
            .await
            .expect_err("failed backend delete must fail the request");
        assert_eq!(*err.code(), s3s::S3ErrorCode::InternalError);
        assert!(svc.has_pending_blob_cleanup());
        assert_eq!(
            blob_rows(&svc).await,
            [0],
            "released row must remain after a failed backend delete"
        );

        svc.backend.fail_deletes(false);
        svc.delete_object_inner(delete_object_req("b", "k"))
            .await
            .expect("retry succeeds");
        assert!(!svc.has_pending_blob_cleanup());
        assert!(
            blob_rows(&svc).await.is_empty(),
            "retry must delete the pending released row"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn missing_delete_skips_reconcile_when_no_cleanup_is_pending() {
        let svc = service(true).await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo.redb_store().seed_blob(&BlobRow {
            id: "old-orphan".into(),
            size: 1,
            refs: 0,
            created_at: chrono::Local::now().to_utc() - chrono::Duration::hours(2),
        });

        svc.delete_object_inner(delete_object_req("b", "missing"))
            .await
            .expect("a missing key delete must not run cleanup");
        assert!(!svc.has_pending_blob_cleanup());
        assert_eq!(
            blob_rows(&svc).await,
            [0],
            "the old orphan row must stay untouched"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn capped_orphan_candidates_keep_pending_cleanup() {
        let svc = service(true).await;
        svc.mark_blob_cleanup_pending();
        let observed = svc.pending_blob_cleanup.load(Ordering::SeqCst);
        assert!(observed > 0);

        let removed = svc
            .reconcile_orphan_blob_ids(Vec::new(), true, chrono::Local::now().to_utc(), observed)
            .await
            .expect("capped pass");
        assert_eq!(removed, 0);
        assert!(
            svc.pending_blob_cleanup.load(Ordering::SeqCst) > observed,
            "a capped pass must keep pending cleanup"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn stale_reconcile_generation_keeps_pending_cleanup() {
        let svc = service(false).await;
        svc.mark_blob_cleanup_pending();
        let current = svc.pending_blob_cleanup.load(Ordering::SeqCst);

        let older_than = chrono::Local::now().to_utc();
        let removed = svc
            .reconcile_orphan_blob_ids(Vec::new(), false, older_than, current - 1)
            .await
            .expect("clean pass");
        assert_eq!(removed, 0);
        assert_eq!(
            svc.pending_blob_cleanup.load(Ordering::SeqCst),
            current,
            "a concurrent failure increment must survive a stale clear"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn suspended_delete_releases_null_object_blob() {
        let svc = service(false).await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        let blob_id = crate::backend::new_publish_id();
        svc.repo
            .publish_object_with_new_blob(
                blob_id.clone(),
                None,
                "b".into(),
                "k".into(),
                super::repo::ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: serde_json::json!({"item": [{"id": blob_id, "offset": 0, "size": 1}]}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::repo::PutCondition::None,
            )
            .await
            .expect("publish");
        let reader: BoxedAsyncReader = Box::pin(futures::io::Cursor::new(b"x".to_vec()));
        let key = svc
            .backend
            .write(blob_id.clone(), 1, reader)
            .await
            .expect("write backend blob");
        assert_eq!(key, blob_id);

        let res = svc
            .delete_object_inner(delete_object_req("b", "k"))
            .await
            .expect("suspended delete");
        assert_eq!(res.output.delete_marker, Some(true));
        assert_eq!(res.output.version_id.as_deref(), Some("null"));
        assert!(
            blob_rows(&svc).await.is_empty(),
            "removed null object must release its blob row"
        );
        assert!(
            matches!(
                svc.backend.read(blob_id, 0, None).await.expect("read blob"),
                ReadOutcome::Missing
            ),
            "removed null object must delete its backend bytes"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn reconcile_orphan_blobs_removes_backend_bytes_before_rows() {
        let svc = service(true).await;
        let created_at = chrono::Local::now().to_utc() - chrono::Duration::hours(2);
        svc.repo.redb_store().seed_blob(&BlobRow {
            id: "b1".into(),
            size: 1,
            refs: 0,
            created_at,
        });
        svc.repo.redb_store().seed_blob(&BlobRow {
            id: "b2".into(),
            size: 1,
            refs: i64::MIN,
            created_at,
        });

        svc.reconcile_orphan_blobs_at_startup()
            .await
            .expect_err("a failed backend delete must fail the pass");
        assert_eq!(
            blob_rows(&svc).await,
            [0, 0],
            "both rows must survive the failed deletes"
        );

        svc.backend.fail_deletes(false);
        assert_eq!(
            svc.reconcile_orphan_blobs_at_startup()
                .await
                .expect("reconcile"),
            2
        );
        assert!(
            blob_rows(&svc).await.is_empty(),
            "confirmed deletes must drop the rows"
        );
    }
}
