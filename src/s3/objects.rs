use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use base64::Engine;
use s3s::{
    S3Error, S3ErrorCode, S3Request, S3Response, S3Result,
    dto::{
        CommonPrefix, CopyObjectInput, CopyObjectOutput, CopyObjectResult, CopySource,
        DeleteMarkerEntry, DeleteObjectInput, DeleteObjectOutput, DeleteObjectTaggingInput,
        DeleteObjectTaggingOutput, DeleteObjectsInput, DeleteObjectsOutput, DeletedObject, ETag,
        Error, GetObjectAclInput, GetObjectAclOutput, GetObjectInput, GetObjectOutput,
        GetObjectTaggingInput, GetObjectTaggingOutput, HeadObjectInput, HeadObjectOutput,
        ListObjectVersionsInput, ListObjectVersionsOutput, ListObjectsInput, ListObjectsOutput,
        ListObjectsV2Input, ListObjectsV2Output, Object, ObjectVersion, PutObjectAclInput,
        PutObjectAclOutput, PutObjectInput, PutObjectOutput, PutObjectTaggingInput,
        PutObjectTaggingOutput, StreamingBlob,
    },
};
use tracing::instrument;

use super::TeleS3;
use super::helpers::{
    ExpectedChecksums, StreamingBlobExt, build_put_condition, canned_owner, check_conditional_get,
    check_copy_source_conditions, chrono_to_timestamp, delete_marker_error, full_control_grant,
    json_to_metadata, json_to_tag_set, metadata_to_json, percent_decode_strict,
    tagging_header_to_json, tags_to_json, verify_checksums,
};
use super::repo::{ObjectWrite, Repository};
use super::types::{Metadata, MetadataItem};
use crate::backend::{
    Backend, BoxedAsyncReader, ChainReaders, IntegrityDigests, IntegrityReader, ReadOutcome,
    new_publish_id,
};

/// Map one [`ReadOutcome`] to the reader this read path needs.
///
/// The metadata store resolved these blobs before the backend was asked for them. Both non-present variants are failures here. `Missing` means bytes that were promised are gone. `Fault` means the backend cannot serve bytes it holds. Neither is a client error. The object was resolved, so it exists. A `NoSuchKey` would be a lie. Both answer [`S3ErrorCode::InternalError`] with that code's own generic text. What distinguished them reaches the server log, as the fault's error source.
pub(super) fn read_outcome_to_reader(outcome: ReadOutcome) -> S3Result<BoxedAsyncReader> {
    match outcome {
        ReadOutcome::Present(reader) => Ok(reader),
        ReadOutcome::Missing => Err(S3Error::new(S3ErrorCode::InternalError)),
        ReadOutcome::Fault(err) => Err(S3Error::from(err)),
    }
}

/// The S3 API applies this upper bound to `max-keys`. The code silently clamps larger client values. It does not reject them.
pub(super) const MAX_KEYS_CEILING: i32 = 1000;

/// Validate query parameter names and duplicates.
///
/// Authentication parameters and the SDK operation tag are allowed for every
/// operation. All other keys must appear in `allowed`.
pub(super) fn validated_query(
    uri: &http::Uri,
    allowed: &[&str],
) -> S3Result<BTreeMap<String, String>> {
    let Some(raw_query) = uri.query() else {
        return Ok(BTreeMap::new());
    };
    let mut values = BTreeMap::new();
    for pair in raw_query.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = percent_decode_strict(raw_key)?;
        let value = percent_decode_strict(raw_value)?;
        if values.contains_key(&key) {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }
        let permitted = allowed.contains(&key.as_str())
            || key.eq_ignore_ascii_case("x-id")
            || key.to_ascii_lowercase().starts_with("x-amz-")
            || matches!(key.as_str(), "AWSAccessKeyId" | "Signature" | "Expires");
        if !permitted {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }
        values.insert(key, value);
    }
    Ok(values)
}

/// Parse a query value as an `i32` when present.
pub(super) fn query_i32(values: &BTreeMap<String, String>, name: &str) -> S3Result<Option<i32>> {
    values
        .get(name)
        .map(|raw| {
            raw.parse::<i32>()
                .map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))
        })
        .transpose()
}

/// Validate an `encoding-type` value from the parsed input and raw query.
pub(super) fn validate_encoding_type(input: Option<&str>, query: Option<&str>) -> S3Result<()> {
    for value in [input, query].into_iter().flatten() {
        if value != s3s::dto::EncodingType::URL {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }
    }
    Ok(())
}

/// Validate a client-supplied paging size and apply the S3 ceiling.
///
/// `s3s` parses `max-keys` as a plain `i32` with no range check. The code must reject a negative value here. It must not cast that value into a huge unsigned limit further down.
pub(super) fn checked_max_keys(max_keys: Option<i32>) -> S3Result<i32> {
    let raw = max_keys.unwrap_or(MAX_KEYS_CEILING);
    if raw < 0 {
        return Err(S3Error::new(S3ErrorCode::InvalidArgument));
    }
    Ok(raw.min(MAX_KEYS_CEILING))
}

/// Validate the `max-uploads` paging size of `ListMultipartUploads`.
///
/// `max-uploads` shares the same S3 ceiling as `max-keys`. It has the same unset default. The rule lives in one place. This alias keeps the call site in the multipart listing readable.
pub(super) fn checked_max_uploads(max_uploads: Option<i32>) -> S3Result<i32> {
    checked_max_keys(max_uploads)
}

pub(super) fn checked_content_length(content_length: Option<i64>) -> S3Result<u64> {
    let len = content_length.ok_or_else(|| S3Error::new(S3ErrorCode::MissingContentLength))?;
    u64::try_from(len).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))
}

/// Convert a size into the `i64` field that S3 responses carry.
///
/// Object sizes fit in `u32`. The repository rejects larger writes before the
/// response is built. Clamp to `i64::MAX` if a stored row breaks that rule.
/// The response then reports a positive, oversized value instead of a wrapped
/// negative one.
pub(super) fn response_size(size: u64) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

/// Convert a page item count into the `i32` field that S3 responses carry.
///
/// The listing limit never exceeds [`MAX_KEYS_CEILING`]. The count fits in
/// `i32`. Clamp to `i32::MAX` if a future limit breaks that rule.
fn response_count(count: usize) -> i32 {
    i32::try_from(count).unwrap_or(i32::MAX)
}

/// The listing-row fields the rollup reads: key, size and last-modified.
///
/// `ObjectListRow` lives in the repository module. Callers map their rows into this tuple rather than naming the DTO.
type ListRow<'a> = (&'a str, u32, chrono::DateTime<chrono::Utc>);

/// The `CommonPrefix` a key rolls into, or `None` when it is listed whole.
///
/// The code splits the part of `key` after `prefix` at its first `delimiter`. The common prefix is `prefix` plus the segment before it. A key with no delimiter after the prefix is its own `Object`.
pub(crate) fn common_prefix_for(key: &str, prefix: &str, delimiter: &str) -> Option<String> {
    let without_prefix = key.strip_prefix(prefix).unwrap_or(key);

    without_prefix
        .split_once(delimiter)
        .map(|(sub_key, _)| format!("{prefix}{sub_key}{delimiter}"))
}

/// Roll one page of listing rows into `Object`s and `CommonPrefix`es, and derive the cursor that resumes the page after it.
///
/// Both list shapes (v1 and v2) roll up identically. The rule lives here once.
/// `truncated` is the raw-row overflow flag. The cursor is the last row's key.
/// It is present only when that flag is set.
fn rollup_list_page<'a>(
    rows: impl IntoIterator<Item = ListRow<'a>>,
    prefix: &str,
    delimiter: Option<&str>,
    truncated: bool,
) -> (Vec<Object>, Vec<CommonPrefix>, Option<String>) {
    let mut last_key = None;
    let mut contents = Vec::new();
    let mut common_prefixes: Vec<CommonPrefix> = Vec::new();

    for (key, size, last_modified) in rows {
        last_key = Some(key.to_owned());

        match delimiter.and_then(|delimiter| common_prefix_for(key, prefix, delimiter)) {
            Some(common_prefix) => {
                if common_prefixes
                    .last()
                    .and_then(|prefix| prefix.prefix.as_deref())
                    != Some(common_prefix.as_str())
                {
                    common_prefixes.push(CommonPrefix {
                        prefix: Some(common_prefix),
                    });
                }
            }
            None => contents.push(Object {
                key: Some(key.to_owned()),
                size: Some(size.into()),
                last_modified: Some(chrono_to_timestamp(last_modified)),
                ..Default::default()
            }),
        }
    }

    let next_marker = truncated.then_some(last_key).flatten();

    (contents, common_prefixes, next_marker)
}

/// Keeps a copy cleanup failure in the source chain.
///
/// The copy returns its first error. The cleanup error is context only. This
/// value holds the cleanup error as its source. It keeps the first cause as
/// text. `S3Error` lends its source by reference. The code cannot move that
/// source into this value.
#[derive(Debug)]
struct CopyCleanupFailure {
    cleanup: S3Error,
    cause: Option<String>,
}

impl std::fmt::Display for CopyCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.cleanup)?;
        if let Some(cause) = self.cause.as_deref() {
            write!(f, " after {cause}")?;
        }
        Ok(())
    }
}

impl std::error::Error for CopyCleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cleanup)
    }
}

impl<B: Backend> TeleS3<B> {
    #[instrument(skip(self), err)]
    pub(crate) async fn put_object_inner(
        &self,
        mut req: S3Request<PutObjectInput>,
    ) -> S3Result<S3Response<PutObjectOutput>> {
        let size = checked_content_length(req.input.content_length)?;

        // The blob row's `size` column is 32-bit; reject an oversized body up
        // front so the failure still precedes the backend write, exactly as
        // it did when the row was inserted separately.
        Repository::checked_size(size)?;

        let condition = build_put_condition(
            req.input.if_match.as_ref(),
            req.input.if_none_match.as_ref(),
        )?;

        self.repo.get_bucket(&req.input.bucket).await?;

        // Fast-fail doomed conditional writes before streaming into the
        // backend; the atomic re-check still happens at publish commit time.
        self.precondition_gate(&req.input.bucket, &req.input.key, &condition)
            .await?;

        let expected = ExpectedChecksums::new(
            req.input.checksum_crc32.clone(),
            req.input.checksum_crc32c.clone(),
            req.input.checksum_sha1.clone(),
            req.input.checksum_sha256.clone(),
        );

        let checksums = expected.to_json()?;

        let reader = {
            let body_stream = req
                .input
                .body
                .take()
                .ok_or_else(|| S3Error::new(S3ErrorCode::IncompleteBody))?;

            body_stream.into_boxed_reader()
        };

        // The publish identifier is captured in an outer option so that the
        // intent can be resolved (or cleared) at the right point later on:
        // resolution must wait until the metadata publish commits, and
        // clearing happens on the checksum/content_md5/discard paths. A
        // `None` here means a zero-size object, which never recorded an
        // intent.
        let mut publish_id: Option<String> = None;

        let (id, hash_md5, computed_crc32, computed_crc32c, computed_sha1, computed_sha256) = {
            let state = Arc::new(Mutex::new(IntegrityDigests::default()));

            let id = if size > 0 {
                let reader_with_hasher = Box::pin(IntegrityReader::new(reader, state.clone()));

                // The publish intent is recorded *before* the backend is
                // called, because the failure this exists for is a call whose
                // answer never arrives. If the row cannot be written the
                // backend must not be called at all: a publish with no record
                // of it is unrecoverable, so failing here is strictly safer.
                let pid = new_publish_id();
                self.repo
                    .record_publish_intent(
                        pid.clone(),
                        req.input.bucket.clone(),
                        req.input.key.clone(),
                        size,
                    )
                    .await?;

                publish_id = Some(pid.clone());

                let id = self
                    .backend
                    .write(pid.clone(), size, reader_with_hasher)
                    .await
                    .map_err(S3Error::from)?;

                // Do NOT resolve the intent here: a later failure (checksum
                // mismatch, content_md5 mismatch, or a failed metadata
                // publish) would otherwise leave a resolved row that the
                // reconciler cannot reclaim. Resolution is deferred until the
                // metadata publish commits (see below).

                Some(id)
            } else {
                None
            };

            let mut guard = state
                .lock()
                .map_err(|_| S3Error::new(S3ErrorCode::InternalError))?;
            let hash_md5 = guard.finalize_md5_reset();
            let computed = (
                guard.finalize_crc32(),
                guard.finalize_crc32c(),
                guard.finalize_sha1(),
                guard.finalize_sha256(),
            );
            drop(guard);

            (id, hash_md5, computed.0, computed.1, computed.2, computed.3)
        };

        // The backend blob now exists but nothing references it yet: its row
        // is written by the publish transaction further down, together with
        // the object row. Verify streaming checksums before that link is
        // made. A mismatch means corrupt transport: drop the backend blob and
        // fail fast so archives never store bad bytes under a good checksum.
        if let Err(e) = verify_checksums(
            computed_crc32,
            computed_crc32c,
            &computed_sha1,
            &computed_sha256,
            &expected,
        ) {
            let discarded = match id {
                Some(id) => self.discard_backend_blobs(vec![id]).await,
                None => true,
            };
            // Clear the intent only after a confirmed delete. If the delete
            // failed, the pending row is the only record of the bytes that
            // are still in the backend.
            if discarded && let Some(pid) = &publish_id {
                let _ = self
                    .repo
                    .clear_publish_intents(std::slice::from_ref(pid))
                    .await;
            }
            return Err(e);
        }

        if let Some(expected) = req.input.content_md5 {
            // Decode instead of comparing strings so padding/whitespace
            // variations in the client header don't cause false mismatches.
            let Ok(expected_digest) = base64::prelude::BASE64_STANDARD.decode(expected.trim())
            else {
                let discarded = match id {
                    Some(id) => self.discard_backend_blobs(vec![id]).await,
                    None => true,
                };
                if discarded && let Some(pid) = &publish_id {
                    let _ = self
                        .repo
                        .clear_publish_intents(std::slice::from_ref(pid))
                        .await;
                }
                return Err(S3Error::new(S3ErrorCode::InvalidDigest));
            };

            if expected_digest[..] != hash_md5[..] {
                let discarded = match id {
                    Some(id) => self.discard_backend_blobs(vec![id]).await,
                    None => true,
                };

                // Clear the intent only after a confirmed delete. If the
                // delete failed, the pending row is the only record of the
                // bytes that are still in the backend.
                if discarded && let Some(pid) = &publish_id {
                    let _ = self
                        .repo
                        .clear_publish_intents(std::slice::from_ref(pid))
                        .await;
                }

                return Err(S3Error::new(S3ErrorCode::BadDigest));
            }
        }

        let etag = Some(hex::encode(hash_md5));

        let content_json = {
            let mut content = Metadata { item: vec![] };

            if let Some(id) = id.clone() {
                content.item.push(MetadataItem {
                    id,
                    offset: 0,
                    size,
                });
            }

            serde_json::to_value(&content).map_err(S3Error::internal_error)?
        };

        let tags = tagging_header_to_json(req.input.tagging.as_deref())?;

        let data = ObjectWrite {
            size,
            content_type: req.input.content_type.take(),
            etag: etag.clone(),
            content: content_json,
            user_metadata: metadata_to_json(req.input.metadata.take()),
            checksums: checksums.clone(),
            tags,
        };

        let (version_id, released, versioned) = {
            let bucket = req.input.bucket.clone();
            let key = req.input.key.clone();

            // The blob row, the object row and the resolved intent are
            // published in ONE transaction: a failure rolls all of them back,
            // so no orphaned blob row and no pending intent for a live
            // object can survive the write. The caller then drops the backend
            // bytes the rolled-back row would have owned.
            let result = match (publish_id.as_deref(), id.clone()) {
                (Some(pid), Some(blob_id)) => {
                    self.repo
                        .publish_object_with_new_blob(
                            blob_id,
                            Some(pid),
                            bucket,
                            key,
                            data,
                            condition,
                        )
                        .await
                }
                (None, None) => self.repo.cas_put_object(bucket, key, data, condition).await,
                // The identifier and the blob are set together by the
                // `size > 0` branch above.
                _ => Err(S3Error::internal_error(std::io::Error::other(
                    "a write with a blob must carry a publish intent",
                ))),
            };

            match result {
                Ok(output) => output,
                Err(err) => {
                    if let Some(id) = id {
                        let _ = self.discard_backend_blobs(vec![id]).await;
                    }
                    // Leave the intent pending: the reconciler can reclaim
                    // the (possibly published) backend blob. Do NOT clear it.
                    return Err(err);
                }
            }
        };

        self.release_committed_blobs(released, "put_object").await;

        let stored_checksums = ExpectedChecksums::from_json(&checksums);

        let response_version_id = if versioned { Some(version_id) } else { None };

        let res = S3Response::new(PutObjectOutput {
            e_tag: etag.map(ETag::Strong),
            size: Some(response_size(size)),
            checksum_crc32: stored_checksums.crc32,
            checksum_crc32c: stored_checksums.crc32c,
            checksum_sha1: stored_checksums.sha1,
            checksum_sha256: stored_checksums.sha256,
            version_id: response_version_id,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn copy_object_inner(
        &self,
        req: S3Request<CopyObjectInput>,
    ) -> S3Result<S3Response<CopyObjectOutput>> {
        if let Some(directive) = req.input.metadata_directive.as_ref()
            && !matches!(directive.as_str(), "COPY" | "REPLACE")
        {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }
        if let Some(directive) = req.input.tagging_directive.as_ref()
            && !matches!(directive.as_str(), "COPY" | "REPLACE")
        {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }

        let (src_bucket, src_key, src_version_id) = match &req.input.copy_source {
            CopySource::Bucket {
                bucket,
                key,
                version_id,
                ..
            } => (&**bucket, &**key, version_id.as_deref()),
            CopySource::AccessPoint { .. } | CopySource::Outpost { .. } => {
                return Err(S3Error::new(S3ErrorCode::NotImplemented));
            }
        };

        self.repo.get_bucket(src_bucket).await?;
        let model = if let Some(vid) = src_version_id {
            self.repo
                .get_object_version(src_bucket, src_key, vid)
                .await?
        } else {
            self.repo.get_object(src_bucket, src_key).await?
        };

        if model.is_delete_marker {
            return Err(S3Error::new(S3ErrorCode::InvalidRequest));
        }
        check_copy_source_conditions(
            &model,
            req.input.copy_source_if_match.as_ref(),
            req.input.copy_source_if_none_match.as_ref(),
            req.input.copy_source_if_modified_since.as_ref(),
            req.input.copy_source_if_unmodified_since.as_ref(),
        )?;

        let source_versioning = self.repo.get_bucket_versioning(src_bucket).await?;
        let copy_source_version_id = if src_version_id.is_some() || source_versioning.is_some() {
            Some(model.version_id.clone())
        } else {
            None
        };
        let metadata: Metadata =
            serde_json::from_value(model.content).map_err(S3Error::internal_error)?;
        let size = u64::from(model.size);

        // Point the destination at the source's existing backend blobs
        // instead of duplicating them: backends may be capacity-limited,
        // Telegram uploads are expensive, and S3 semantics only require the
        // destination to expose equivalent content.
        //
        // Acquire references BEFORE releasing anything, so copying an
        // object onto itself (or an alias of it) nets out safely.
        let acquire_items: Vec<(String, u64)> = metadata
            .item
            .iter()
            .map(|v| (v.id.clone(), v.size))
            .collect();
        self.repo.acquire_blob_refs(&acquire_items).await?;

        // The destination now owns references on the source blobs. If a later
        // step fails before the destination commit, release those references
        // before the error returns. The acquire runs before any release, so a
        // self-copy keeps its references.
        let mut destination_committed = false;
        let result: S3Result<S3Response<CopyObjectOutput>> = async {
            let content_json = serde_json::to_value(&metadata).map_err(S3Error::internal_error)?;

            let is_replace = req
                .input
                .metadata_directive
                .as_ref()
                .is_some_and(|d| d.as_str() == "REPLACE");

            let user_metadata = if is_replace {
                metadata_to_json(req.input.metadata.clone())
            } else {
                // AWS MetadataDirective defaults to COPY; carry source metadata.
                model.user_metadata.clone()
            };

            // Content-Type follows the same directive semantics in S3; when
            // REPLACE is specified the request value (if any) takes effect,
            // otherwise the source is preserved.
            let content_type = if is_replace {
                req.input
                    .content_type
                    .clone()
                    .or(model.content_type.clone())
            } else {
                model.content_type.clone()
            };

            // The bytes are identical on a copy, so source checksums remain
            // valid even when the metadata directive replaces metadata.
            let checksums = model.checksums.clone();

            // TaggingDirective defaults to COPY; REPLACE takes x-amz-tagging.
            let is_tag_replace = req
                .input
                .tagging_directive
                .as_ref()
                .is_some_and(|d| d.as_str() == "REPLACE");
            let tags = if is_tag_replace {
                tagging_header_to_json(req.input.tagging.as_deref())?
            } else {
                model.tags.clone()
            };

            let data = ObjectWrite {
                size,
                content_type,
                etag: model.etag.clone(),
                content: content_json,
                user_metadata,
                checksums,
                tags,
            };

            let (version_id, released, versioned, destination_last_modified) = self
                .repo
                .upsert_object(req.input.bucket.clone(), req.input.key.clone(), data)
                .await?;
            destination_committed = true;

            self.release_committed_blobs(released, "copy_object").await;

            let response_version_id = if versioned { Some(version_id) } else { None };

            let res = S3Response::new(CopyObjectOutput {
                copy_object_result: Some(CopyObjectResult {
                    e_tag: model.etag.map(ETag::Strong),
                    last_modified: Some(chrono_to_timestamp(destination_last_modified)),
                    ..Default::default()
                }),
                version_id: response_version_id,
                copy_source_version_id,
                ..Default::default()
            });

            Ok(res)
        }
        .await;

        match result {
            Ok(res) => Ok(res),
            Err(mut err) => {
                if !destination_committed {
                    let ids: Vec<String> = acquire_items.iter().map(|(id, _)| id.clone()).collect();
                    if let Err(cleanup_err) = self.release_blobs(ids).await {
                        // The first error stays the returned error. The
                        // cleanup error is context. A failed cleanup must not
                        // hide the error that caused the compensation.
                        tracing::warn!(
                            error.message = %cleanup_err,
                            "The copy cleanup could not release the acquired blob references"
                        );
                        let cause = err.source().map(ToString::to_string);
                        err.set_source(Box::new(CopyCleanupFailure {
                            cleanup: cleanup_err,
                            cause,
                        }));
                    }
                }
                Err(err)
            }
        }
    }

    /// Resolve the object a read (`GetObject` / `HeadObject`) addresses.
    ///
    /// Addressing a delete marker by version is `MethodNotAllowed` (405). A latest-key read of one reads as `NoSuchKey`. S3 still reports which marker hides the key. Both operations answer from the same row. The rule lives here once.
    async fn resolve_read_object(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<crate::storage::ObjectRow> {
        self.repo.get_bucket(bucket).await?;
        if let Some(vid) = version_id {
            let model = self.repo.get_object_version(bucket, key, vid).await?;
            if model.is_delete_marker {
                return Err(delete_marker_error(
                    &model.version_id,
                    S3ErrorCode::MethodNotAllowed,
                ));
            }
            return Ok(model);
        }

        // One latest-row read covers both the object and the delete-marker case.
        match self.repo.get_latest_raw(bucket, key).await? {
            Some(model) if !model.is_delete_marker => Ok(model),
            Some(marker) if marker.is_delete_marker => Err(delete_marker_error(
                &marker.version_id,
                S3ErrorCode::NoSuchKey,
            )),
            _ => Err(S3Error::new(S3ErrorCode::NoSuchKey)),
        }
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn get_object_inner(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let model = self
            .resolve_read_object(
                &req.input.bucket,
                &req.input.key,
                req.input.version_id.as_deref(),
            )
            .await?;

        check_conditional_get(
            &model,
            req.input.if_match.as_ref(),
            req.input.if_none_match.as_ref(),
            req.input.if_modified_since.as_ref(),
            req.input.if_unmodified_since.as_ref(),
        )?;

        let metadata: Metadata =
            serde_json::from_value(model.content).map_err(S3Error::internal_error)?;

        let full_size = u64::from(model.size);
        let (mut offset, mut remain_length, content_range) = if let Some(range) = req.input.range {
            let r = range.check(full_size)?;
            // `check` yields a half-open range. Content-Range uses an
            // inclusive end, so subtract one from the exclusive end.
            let first = r.start;
            let last = r.end.saturating_sub(1);
            let content_range = format!("bytes {first}-{last}/{full_size}");
            (first, r.end - first, Some(content_range))
        } else {
            (0, full_size, None)
        };

        let content_length = remain_length;

        let reader_futures = metadata.item.into_iter().filter_map(|item| {
            if remain_length == 0 {
                return None;
            }

            let item_size = item.size;

            if offset >= item_size {
                offset -= item_size;
                return None;
            }

            let local_offset = offset;
            let bytes_available = item_size - local_offset;
            let take_amount = std::cmp::min(bytes_available, remain_length);

            offset = 0;
            remain_length -= take_amount;

            // Items may be slices of larger shared blobs, so the read
            // position is the item's own blob offset plus the walk offset.
            let reader = self
                .backend
                .read(item.id, item.offset + local_offset, Some(take_amount));

            Some(reader)
        });
        let readers = futures::future::try_join_all(reader_futures)
            .await
            .map_err(S3Error::from)?
            .into_iter()
            .map(read_outcome_to_reader)
            .collect::<S3Result<Vec<_>>>()?;

        let chain_readers = ChainReaders::from_vec(readers);

        let body = StreamingBlob::wrap(chain_readers);

        let object_metadata = json_to_metadata(&model.user_metadata);
        let checksum_mode_enabled = req
            .input
            .checksum_mode
            .as_ref()
            .is_some_and(|mode| mode.as_str() == s3s::dto::ChecksumMode::ENABLED);
        let stored_checksums = if checksum_mode_enabled && content_range.is_none() {
            ExpectedChecksums::from_json(&model.checksums)
        } else {
            ExpectedChecksums::default()
        };

        let versioning = self.repo.get_bucket_versioning(&req.input.bucket).await?;
        let response_version_id = if versioning.is_some() {
            Some(model.version_id.clone())
        } else {
            None
        };

        let is_ranged = content_range.is_some();
        let mut res = S3Response::new(GetObjectOutput {
            accept_ranges: Some("bytes".to_string()),
            content_type: model.content_type,
            content_length: Some(response_size(content_length)),
            content_range,
            last_modified: Some(chrono_to_timestamp(model.last_modified)),
            e_tag: model.etag.map(ETag::Strong),
            metadata: object_metadata,
            body: Some(body),
            checksum_crc32: stored_checksums.crc32,
            checksum_crc32c: stored_checksums.crc32c,
            checksum_sha1: stored_checksums.sha1,
            checksum_sha256: stored_checksums.sha256,
            version_id: response_version_id,
            ..Default::default()
        });
        res.status = Some(if is_ranged {
            http::StatusCode::PARTIAL_CONTENT
        } else {
            http::StatusCode::OK
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn head_object_inner(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        let model = self
            .resolve_read_object(
                &req.input.bucket,
                &req.input.key,
                req.input.version_id.as_deref(),
            )
            .await?;

        check_conditional_get(
            &model,
            req.input.if_match.as_ref(),
            req.input.if_none_match.as_ref(),
            req.input.if_modified_since.as_ref(),
            req.input.if_unmodified_since.as_ref(),
        )?;

        let checksum_mode_enabled = req
            .input
            .checksum_mode
            .as_ref()
            .is_some_and(|mode| mode.as_str() == s3s::dto::ChecksumMode::ENABLED);
        let stored_checksums = if checksum_mode_enabled {
            ExpectedChecksums::from_json(&model.checksums)
        } else {
            ExpectedChecksums::default()
        };

        let versioning = self.repo.get_bucket_versioning(&req.input.bucket).await?;
        let response_version_id = if versioning.is_some() {
            Some(model.version_id.clone())
        } else {
            None
        };

        let res = S3Response::new(HeadObjectOutput {
            accept_ranges: Some("bytes".to_string()),
            content_length: Some(i64::from(model.size)),
            content_type: model.content_type,
            last_modified: Some(chrono_to_timestamp(model.last_modified)),
            e_tag: model.etag.map(ETag::Strong),
            metadata: json_to_metadata(&model.user_metadata),
            checksum_crc32: stored_checksums.crc32,
            checksum_crc32c: stored_checksums.crc32c,
            checksum_sha1: stored_checksums.sha1,
            checksum_sha256: stored_checksums.sha256,
            version_id: response_version_id,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn delete_object_inner(
        &self,
        req: S3Request<DeleteObjectInput>,
    ) -> S3Result<S3Response<DeleteObjectOutput>> {
        let version_id_opt = req.input.version_id.clone();
        let (deleted_opt, is_marker) = self
            .repo
            .delete_object_versioned(&req.input.bucket, &req.input.key, version_id_opt.as_deref())
            .await?;

        // If we permanently deleted a version that had blobs, release them.
        if let Some(model) = deleted_opt.clone()
            && !model.is_delete_marker
        {
            let metadata: Metadata =
                serde_json::from_value(model.content.clone()).map_err(S3Error::internal_error)?;
            let ids: Vec<String> = metadata.item.iter().map(|item| item.id.clone()).collect();
            let failed = self.release_blobs_reporting(ids).await?;
            if !failed.is_empty() {
                return Err(S3Error::internal_error(std::io::Error::other(
                    "backend delete failed for released object blobs",
                )));
            }
        }
        // If we created a delete marker, `deleted_opt` is the marker; no blobs to release.
        if deleted_opt.is_none() && !is_marker && self.has_pending_blob_cleanup() {
            self.reconcile_orphan_blobs().await?;
        }

        let removed_delete_marker = deleted_opt.as_ref().is_some_and(|m| m.is_delete_marker);
        let response_version_id = deleted_opt
            .as_ref()
            .map(|m| m.version_id.clone())
            .or_else(|| version_id_opt.clone());
        let delete_marker = if is_marker || removed_delete_marker {
            Some(true)
        } else {
            None
        };

        let res = S3Response::with_status(
            DeleteObjectOutput {
                version_id: response_version_id,
                delete_marker,
                ..Default::default()
            },
            http::StatusCode::NO_CONTENT,
        );

        Ok(res)
    }

    /// Validate metadata on the row a permanent delete will remove.
    ///
    /// A parse failure keeps the row and its blob references. The caller
    /// reports that failure for the key and skips the delete. A missing row
    /// is idempotent.
    async fn validate_delete_target_metadata(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<()> {
        let target = version_id.unwrap_or("null");
        let row = match self.repo.get_object_version(bucket, key, target).await {
            Ok(row) => row,
            Err(err) if *err.code() == S3ErrorCode::NoSuchKey => return Ok(()),
            Err(err) => return Err(err),
        };
        if row.is_delete_marker {
            return Ok(());
        }
        let _metadata: Metadata = serde_json::from_value(row.content).map_err(|err| {
            tracing::warn!(error.message = %err, "The server cannot parse the stored object metadata");
            S3Error::internal_error(std::io::Error::other(
                "The server cannot parse the stored object metadata",
            ))
        })?;
        Ok(())
    }

    /// Return blob ids from a row that the delete operation removed.
    fn deleted_blob_ids(row: &crate::storage::ObjectRow) -> S3Result<Vec<String>> {
        if row.is_delete_marker {
            return Ok(Vec::new());
        }
        let metadata: Metadata = serde_json::from_value(row.content.clone()).map_err(|err| {
            tracing::warn!(error.message = %err, "The server cannot parse the stored object metadata");
            S3Error::internal_error(std::io::Error::other(
                "The server cannot parse the stored object metadata",
            ))
        })?;
        Ok(metadata.item.into_iter().map(|item| item.id).collect())
    }

    pub(crate) async fn delete_objects_inner(
        &self,
        req: S3Request<DeleteObjectsInput>,
    ) -> S3Result<S3Response<DeleteObjectsOutput>> {
        // Version-aware bulk delete: each object may carry a versionId.
        // Per-key failures are reported in the `errors` list (S3 semantics);
        // only whole-request failures (e.g. blob GC) abort with Err.
        // One `Deleted` entry is emitted per requested object, in request
        // order, so duplicate keys and distinct versions are all reported.
        let mut deleted_objects: Vec<DeletedObject> = Vec::new();
        let mut all_blob_ids: Vec<String> = Vec::new();
        let mut errors: Vec<Error> = Vec::new();
        let mut saw_missing = false;
        // A missing bucket is a real S3 answer, not a database fault: it is
        // reported per key below alongside every other per-key failure. Only a
        // genuine repository error aborts the whole request -- letting one
        // through as "unversioned" would take the destructive permanent-delete
        // path and discard the previous versions.
        let bucket_versioning = match self.repo.get_bucket_versioning(&req.input.bucket).await {
            Ok(versioning) => versioning,
            Err(err) if *err.code() == S3ErrorCode::NoSuchBucket => None,
            Err(err) => return Err(err),
        };
        let is_versioned = bucket_versioning.as_deref() == Some("Enabled");

        for obj in req.input.delete.objects.clone() {
            let vid = obj.version_id.clone();
            if is_versioned {
                if vid.is_some()
                    && let Err(err) = self
                        .validate_delete_target_metadata(
                            &req.input.bucket,
                            &obj.key,
                            vid.as_deref(),
                        )
                        .await
                {
                    errors.push(delete_key_error(obj.key.clone(), vid.clone(), &err));
                    continue;
                }
                match self
                    .repo
                    .delete_object_versioned(&req.input.bucket, &obj.key, vid.as_deref())
                    .await
                {
                    Ok((Some(m), is_marker)) => {
                        if !m.is_delete_marker && !is_marker {
                            all_blob_ids.extend(Self::deleted_blob_ids(&m)?);
                        }
                        if is_marker {
                            deleted_objects.push(DeletedObject {
                                key: Some(m.id.clone()),
                                delete_marker: Some(true),
                                delete_marker_version_id: Some(m.version_id.clone()),
                                ..Default::default()
                            });
                        } else {
                            let removed_marker = m.is_delete_marker;
                            deleted_objects.push(DeletedObject {
                                key: Some(m.id.clone()),
                                version_id: Some(m.version_id.clone()),
                                delete_marker: if removed_marker { Some(true) } else { None },
                                delete_marker_version_id: if removed_marker {
                                    Some(m.version_id.clone())
                                } else {
                                    None
                                },
                            });
                        }
                    }
                    Ok((None, _)) => {
                        // Idempotent delete of non-existent key: S3 still
                        // reports the key as deleted.
                        saw_missing = true;
                        deleted_objects.push(DeletedObject {
                            key: Some(obj.key.clone()),
                            version_id: vid.clone(),
                            ..Default::default()
                        });
                    }
                    Err(e) if *e.code() == S3ErrorCode::NoSuchKey => {
                        // Permanent delete of a non-existent version is
                        // idempotent: report as deleted.
                        saw_missing = true;
                        deleted_objects.push(DeletedObject {
                            key: Some(obj.key.clone()),
                            version_id: vid.clone(),
                            ..Default::default()
                        });
                    }
                    Err(e) => {
                        errors.push(delete_key_error(obj.key.clone(), vid.clone(), &e));
                    }
                }
            } else {
                // Non-versioned: pass a versionId through to the repo, where it
                // addresses the "null" version on match and is an idempotent
                // NoSuchKey otherwise. Never silently skip the delete.
                if let Err(err) = self
                    .validate_delete_target_metadata(&req.input.bucket, &obj.key, vid.as_deref())
                    .await
                {
                    errors.push(delete_key_error(obj.key.clone(), vid.clone(), &err));
                    continue;
                }
                match self
                    .repo
                    .delete_object_versioned(&req.input.bucket, &obj.key, vid.as_deref())
                    .await
                {
                    Ok((Some(m), is_marker)) => {
                        if !m.is_delete_marker {
                            all_blob_ids.extend(Self::deleted_blob_ids(&m)?);
                        }
                        if is_marker {
                            deleted_objects.push(DeletedObject {
                                key: Some(m.id.clone()),
                                delete_marker: Some(true),
                                delete_marker_version_id: Some(m.version_id.clone()),
                                ..Default::default()
                            });
                        } else {
                            let removed_marker = m.is_delete_marker;
                            deleted_objects.push(DeletedObject {
                                key: Some(m.id.clone()),
                                version_id: vid.as_ref().map(|_| m.version_id.clone()),
                                delete_marker: if removed_marker { Some(true) } else { None },
                                delete_marker_version_id: if removed_marker {
                                    Some(m.version_id.clone())
                                } else {
                                    None
                                },
                            });
                        }
                    }
                    Ok((None, _)) => {
                        saw_missing = true;
                        deleted_objects.push(DeletedObject {
                            key: Some(obj.key.clone()),
                            version_id: obj.version_id.clone(),
                            ..Default::default()
                        });
                    }
                    Err(e) if *e.code() == S3ErrorCode::NoSuchKey => {
                        saw_missing = true;
                        deleted_objects.push(DeletedObject {
                            key: Some(obj.key.clone()),
                            version_id: obj.version_id.clone(),
                            ..Default::default()
                        });
                    }
                    Err(e) => {
                        errors.push(delete_key_error(obj.key.clone(), vid.clone(), &e));
                    }
                }
            }
        }

        // Release blobs of permanently deleted data versions. GC of shared
        // blobs is scoped to these ids.
        if !all_blob_ids.is_empty() {
            let failed = self.release_blobs_reporting(all_blob_ids).await?;
            if !failed.is_empty() {
                return Err(S3Error::internal_error(std::io::Error::other(
                    "backend delete failed for released object blobs",
                )));
            }
        }
        if saw_missing && self.has_pending_blob_cleanup() {
            self.reconcile_orphan_blobs().await?;
        }

        let quiet = req.input.delete.quiet.unwrap_or(false);
        let deleted = if quiet { None } else { Some(deleted_objects) };

        let res = S3Response::new(DeleteObjectsOutput {
            deleted,
            errors: if errors.is_empty() {
                None
            } else {
                Some(errors)
            },
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn list_objects_inner(
        &self,
        req: S3Request<ListObjectsInput>,
    ) -> S3Result<S3Response<ListObjectsOutput>> {
        let query = validated_query(
            &req.uri,
            &["prefix", "delimiter", "marker", "max-keys", "encoding-type"],
        )?;
        validate_encoding_type(
            req.input.encoding_type.as_ref().map(|value| value.as_str()),
            query.get("encoding-type").map(String::as_str),
        )?;
        if let Some(raw_max_keys) = query_i32(&query, "max-keys")? {
            checked_max_keys(Some(raw_max_keys))?;
        }
        self.repo.get_bucket(&req.input.bucket).await?;
        let max_keys = checked_max_keys(req.input.max_keys)?;
        let limit =
            u64::try_from(max_keys).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;

        // Fetch one extra row to detect truncation without a false
        // positive when exactly `limit` items remain.
        let mut models = self
            .repo
            .list_objects(
                &req.input.bucket,
                req.input.prefix.clone(),
                req.input.delimiter.clone(),
                req.input.marker.clone(),
                limit.saturating_add(1),
            )
            .await?;

        let is_truncated = models.len() as u64 > limit;
        if is_truncated {
            models.pop();
        }

        let (contents, common_prefixes, next_marker) = rollup_list_page(
            models
                .iter()
                .map(|model| (model.id.as_str(), model.size, model.last_modified)),
            req.input.prefix.as_deref().unwrap_or_default(),
            req.input.delimiter.as_deref(),
            is_truncated,
        );

        let is_truncated = next_marker.is_some();

        let res = S3Response::new(ListObjectsOutput {
            contents: Some(contents),
            common_prefixes: Some(common_prefixes),
            is_truncated: Some(is_truncated),
            marker: req.input.marker,
            next_marker,
            max_keys: Some(max_keys),
            name: Some(req.input.bucket),
            prefix: req.input.prefix,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn list_objects_v2_inner(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let query = validated_query(
            &req.uri,
            &[
                "list-type",
                "continuation-token",
                "start-after",
                "fetch-owner",
                "prefix",
                "delimiter",
                "max-keys",
                "encoding-type",
            ],
        )?;
        if query.get("list-type").is_some_and(|value| value != "2") {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }
        validate_encoding_type(
            req.input.encoding_type.as_ref().map(|value| value.as_str()),
            query.get("encoding-type").map(String::as_str),
        )?;
        if let Some(raw_max_keys) = query_i32(&query, "max-keys")? {
            checked_max_keys(Some(raw_max_keys))?;
        }
        self.repo.get_bucket(&req.input.bucket).await?;
        let max_keys = checked_max_keys(req.input.max_keys)?;
        let limit =
            u64::try_from(max_keys).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;

        // Fetch one extra row to detect truncation without a false
        // positive when exactly `limit` items remain.
        let mut models = self
            .repo
            .list_objects(
                &req.input.bucket,
                req.input.prefix.clone(),
                req.input.delimiter.clone(),
                // start-after only applies to the first page; once a
                // continuation token is present it takes precedence.
                req.input
                    .continuation_token
                    .clone()
                    .or(req.input.start_after.clone()),
                limit.saturating_add(1),
            )
            .await?;

        let is_truncated = models.len() as u64 > limit;
        if is_truncated {
            models.pop();
        }

        let (contents, common_prefixes, next_marker) = rollup_list_page(
            models
                .iter()
                .map(|model| (model.id.as_str(), model.size, model.last_modified)),
            req.input.prefix.as_deref().unwrap_or_default(),
            req.input.delimiter.as_deref(),
            is_truncated,
        );

        let is_truncated = next_marker.is_some();
        let key_count = contents.len() + common_prefixes.len();

        let res = S3Response::new(ListObjectsV2Output {
            contents: Some(contents),
            common_prefixes: Some(common_prefixes),
            is_truncated: Some(is_truncated),
            next_continuation_token: next_marker,
            key_count: Some(response_count(key_count)),
            max_keys: Some(max_keys),
            name: Some(req.input.bucket),
            prefix: req.input.prefix,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn list_object_versions_inner(
        &self,
        req: S3Request<ListObjectVersionsInput>,
    ) -> S3Result<S3Response<ListObjectVersionsOutput>> {
        let query = validated_query(
            &req.uri,
            &[
                "versions",
                "prefix",
                "delimiter",
                "key-marker",
                "version-id-marker",
                "max-keys",
                "encoding-type",
            ],
        )?;
        validate_encoding_type(
            req.input.encoding_type.as_ref().map(|value| value.as_str()),
            query.get("encoding-type").map(String::as_str),
        )?;
        if let Some(raw_max_keys) = query_i32(&query, "max-keys")? {
            checked_max_keys(Some(raw_max_keys))?;
        }
        self.repo.get_bucket(&req.input.bucket).await?;
        let max_keys = checked_max_keys(req.input.max_keys)?;
        let limit =
            usize::try_from(max_keys).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;
        let (versions, delete_markers) = if max_keys == 0 {
            (Vec::new(), Vec::new())
        } else {
            // Fetch one extra row so truncation is detected from actual
            // remaining data instead of guessing from a full page.
            let fetch_max = max_keys.saturating_add(1);
            self.repo
                .list_object_versions(
                    &req.input.bucket,
                    req.input.prefix.clone(),
                    req.input.delimiter.clone(),
                    req.input.key_marker.clone(),
                    req.input.version_id_marker.clone(),
                    Some(fetch_max),
                )
                .await?
        };

        // Recombine in global order (key asc, last-modified desc) so the
        // truncation cursor points at the true last returned entry,
        // regardless of how versions and delete markers interleave.
        let mut combined = versions
            .into_iter()
            .chain(delete_markers)
            .collect::<Vec<_>>();
        combined.sort_by(|a, b| {
            a.id.cmp(&b.id)
                .then_with(|| b.last_modified.cmp(&a.last_modified))
                .then_with(|| a.version_id.cmp(&b.version_id))
        });

        let is_truncated = limit > 0 && combined.len() > limit;
        if is_truncated {
            combined.pop();
        }
        let (next_key_marker, next_version_id_marker) = if is_truncated {
            match combined.last() {
                Some(last) => (Some(last.id.clone()), Some(last.version_id.clone())),
                None => (None, None),
            }
        } else {
            (None, None)
        };

        // The repository returns projected listing rows, not full
        // `object::Model`s: this handler reads only `id`, `version_id`,
        // `is_latest`, `is_delete_marker`, `size`, `last_modified` and `etag`,
        // so the JSON columns are never fetched.
        let mut versions: Vec<_> = Vec::new();
        let mut delete_markers: Vec<_> = Vec::new();
        for m in combined {
            if m.is_delete_marker {
                delete_markers.push(m);
            } else {
                versions.push(m);
            }
        }

        // Build common prefixes if delimiter present - similar to list_objects but for versions we need to deduplicate prefixes from all keys
        let delimiter = req.input.delimiter.clone();
        let prefix = req.input.prefix.clone().unwrap_or_default();
        let mut common_prefixes_set = BTreeSet::new();
        let mut filtered_versions: Vec<_> = Vec::new();
        let mut filtered_delete_markers: Vec<_> = Vec::new();

        if let Some(del) = delimiter.clone() {
            for v in &versions {
                if let Some(key) = v.id.strip_prefix(&prefix)
                    && let Some((pre, _)) = key.split_once(&del)
                {
                    common_prefixes_set.insert(format!("{prefix}{pre}{del}"));
                    continue;
                }
                filtered_versions.push(v.clone());
            }
            for d in &delete_markers {
                if let Some(key) = d.id.strip_prefix(&prefix)
                    && let Some((pre, _)) = key.split_once(&del)
                {
                    common_prefixes_set.insert(format!("{prefix}{pre}{del}"));
                    continue;
                }
                filtered_delete_markers.push(d.clone());
            }
        } else {
            filtered_versions = versions;
            filtered_delete_markers = delete_markers;
        }

        let common_prefixes = if common_prefixes_set.is_empty() {
            None
        } else {
            Some(
                common_prefixes_set
                    .into_iter()
                    .map(|p| s3s::dto::CommonPrefix { prefix: Some(p) })
                    .collect(),
            )
        };

        let versions_out: Vec<ObjectVersion> = filtered_versions
            .into_iter()
            .map(|m| ObjectVersion {
                key: Some(m.id.clone()),
                version_id: Some(m.version_id.clone()),
                is_latest: Some(m.is_latest),
                last_modified: Some(chrono_to_timestamp(m.last_modified)),
                e_tag: m.etag.clone().map(ETag::Strong),
                size: Some(i64::from(m.size)),
                storage_class: Some(s3s::dto::ObjectVersionStorageClass::from_static(
                    s3s::dto::ObjectVersionStorageClass::STANDARD,
                )),
                owner: Some(canned_owner()),
                ..Default::default()
            })
            .collect();

        let delete_markers_out: Vec<DeleteMarkerEntry> = filtered_delete_markers
            .into_iter()
            .map(|m| DeleteMarkerEntry {
                key: Some(m.id.clone()),
                version_id: Some(m.version_id.clone()),
                is_latest: Some(m.is_latest),
                last_modified: Some(chrono_to_timestamp(m.last_modified)),
                owner: Some(canned_owner()),
            })
            .collect();

        Ok(S3Response::new(ListObjectVersionsOutput {
            name: Some(req.input.bucket.clone()),
            prefix: req.input.prefix.clone(),
            key_marker: req.input.key_marker.clone(),
            version_id_marker: req.input.version_id_marker.clone(),
            max_keys: Some(max_keys),
            is_truncated: Some(is_truncated),
            next_key_marker,
            next_version_id_marker,
            versions: if versions_out.is_empty() {
                None
            } else {
                Some(versions_out)
            },
            delete_markers: if delete_markers_out.is_empty() {
                None
            } else {
                Some(delete_markers_out)
            },
            common_prefixes,
            delimiter: req.input.delimiter.clone(),
            ..Default::default()
        }))
    }

    /// Confirm the addressed object exists before answering an ACL request.
    ///
    /// Both ACL verbs answer from the same canned grant. They differ only in
    /// whether they are addressed to a specific version. Delete markers use the
    /// same read errors as GetObject and HeadObject.
    async fn ensure_object_exists(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> S3Result<()> {
        self.resolve_read_object(bucket, key, version_id).await?;
        Ok(())
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn get_object_acl_inner(
        &self,
        req: S3Request<GetObjectAclInput>,
    ) -> S3Result<S3Response<GetObjectAclOutput>> {
        self.ensure_object_exists(
            &req.input.bucket,
            &req.input.key,
            req.input.version_id.as_deref(),
        )
        .await?;
        Ok(S3Response::new(GetObjectAclOutput {
            owner: Some(canned_owner()),
            grants: Some(vec![full_control_grant()]),
            ..Default::default()
        }))
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn put_object_acl_inner(
        &self,
        req: S3Request<PutObjectAclInput>,
    ) -> S3Result<S3Response<PutObjectAclOutput>> {
        self.ensure_object_exists(
            &req.input.bucket,
            &req.input.key,
            req.input.version_id.as_deref(),
        )
        .await?;
        Ok(S3Response::new(PutObjectAclOutput::default()))
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn get_object_tagging_inner(
        &self,
        req: S3Request<GetObjectTaggingInput>,
    ) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        let model = self
            .resolve_read_object(
                &req.input.bucket,
                &req.input.key,
                req.input.version_id.as_deref(),
            )
            .await?;
        let version_id = {
            let vs = self.repo.get_bucket_versioning(&req.input.bucket).await?;
            if vs.is_some() {
                Some(model.version_id.clone())
            } else {
                None
            }
        };
        Ok(S3Response::new(GetObjectTaggingOutput {
            tag_set: json_to_tag_set(&model.tags),
            version_id,
        }))
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn put_object_tagging_inner(
        &self,
        req: S3Request<PutObjectTaggingInput>,
    ) -> S3Result<S3Response<PutObjectTaggingOutput>> {
        let vid = req.input.version_id.clone();
        self.resolve_read_object(&req.input.bucket, &req.input.key, vid.as_deref())
            .await?;
        let tags = tags_to_json(req.input.tagging)?;
        let version_id = self
            .repo
            .set_object_tags_versioned(&req.input.bucket, &req.input.key, vid.as_deref(), tags)
            .await?;
        Ok(S3Response::new(PutObjectTaggingOutput { version_id }))
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn delete_object_tagging_inner(
        &self,
        req: S3Request<DeleteObjectTaggingInput>,
    ) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
        let vid = req.input.version_id.clone();
        self.resolve_read_object(&req.input.bucket, &req.input.key, vid.as_deref())
            .await?;
        let version_id = self
            .repo
            .set_object_tags_versioned(
                &req.input.bucket,
                &req.input.key,
                vid.as_deref(),
                serde_json::json!([]),
            )
            .await?;
        Ok(S3Response::with_status(
            DeleteObjectTaggingOutput { version_id },
            http::StatusCode::NO_CONTENT,
        ))
    }
}

/// Map a per-key bulk-delete failure to an S3 `DeleteObjects` error entry.
fn delete_key_error(key: String, version_id: Option<String>, err: &S3Error) -> Error {
    Error {
        code: Some(err.code().as_str().to_owned()),
        key: Some(key),
        message: err.message().map(str::to_owned),
        version_id,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use super::*;
    use futures::io::AsyncReadExt;

    use crate::backend::{BackendError, Memory};
    use crate::s3::TeleS3;
    use crate::storage::{Fault, MetadataStore, ObjectRow, PublishIntentRow};

    async fn test_service() -> TeleS3<Memory<1, 1>> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(Memory::default(), store).await.expect("init")
    }

    async fn spacious_service() -> TeleS3<Memory<8, 8>> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(Memory::default(), store).await.expect("init")
    }

    async fn object_blob_id<B: Backend>(svc: &TeleS3<B>, key: &str) -> String {
        let row = svc.repo.get_object("b", key).await.expect("object row");
        let metadata: Metadata = serde_json::from_value(row.content).expect("metadata");

        metadata.item[0].id.clone()
    }

    async fn seed_object_blob<B: Backend>(
        svc: &TeleS3<B>,
        key: &str,
        version_id: &str,
        is_latest: bool,
        blob_id: &str,
    ) {
        svc.repo
            .register_new_blob(blob_id.into(), 1)
            .await
            .expect("register blob");
        svc.repo.redb_store().seed_object(&ObjectRow {
            bucket_id: "b".into(),
            id: key.into(),
            version_id: version_id.into(),
            is_latest,
            is_delete_marker: false,
            size: 1,
            last_modified: chrono::Local::now().to_utc(),
            content_type: None,
            etag: Some("etag".into()),
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksums: serde_json::json!({}),
            content: serde_json::json!({"item": [{"id": blob_id, "offset": 0, "size": 1}]}),
        });
    }

    /// A backend whose writes can fail on demand. The test observes what the publish intent survives.
    struct FlakyWrite {
        inner: Memory<8, 8>,
        fail_write: std::sync::atomic::AtomicBool,
        fail_delete: std::sync::atomic::AtomicBool,
    }

    impl FlakyWrite {
        fn fail_writes(&self, fail: bool) {
            self.fail_write
                .store(fail, std::sync::atomic::Ordering::SeqCst);
        }

        fn fail_deletes(&self, fail: bool) {
            self.fail_delete
                .store(fail, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl Backend for FlakyWrite {
        async fn write(
            &self,
            publish_id: String,
            size: u64,
            reader: BoxedAsyncReader,
        ) -> Result<String, BackendError> {
            if self.fail_write.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(BackendError::Other("write refused".into()));
            }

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
            if self.fail_delete.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(BackendError::Other("delete refused".into()));
            }
            self.inner.delete(key).await
        }

        async fn reclaim_publish(
            &self,
            publish_id: String,
        ) -> Result<crate::backend::ReclaimOutcome, BackendError> {
            self.inner.reclaim_publish(publish_id).await
        }
    }

    async fn flaky_write_service() -> TeleS3<FlakyWrite> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(
            FlakyWrite {
                inner: Memory::default(),
                fail_write: std::sync::atomic::AtomicBool::new(false),
                fail_delete: std::sync::atomic::AtomicBool::new(false),
            },
            store,
        )
        .await
        .expect("init")
    }

    async fn intents(svc: &TeleS3<impl Backend>) -> Vec<PublishIntentRow> {
        svc.repo.redb_store().all_publish_intents()
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn a_present_read_outcome_yields_the_reader() {
        let reader: BoxedAsyncReader = Box::pin(futures::io::Cursor::new(b"bytes".to_vec()));

        assert!(read_outcome_to_reader(ReadOutcome::Present(reader)).is_ok());
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn a_missing_read_outcome_is_an_internal_error_and_never_no_such_key() {
        // The metadata row promised these bytes before the backend was
        // called, so a genuine absence here is lost data, not a missing
        // object. This is the behaviour the old `Option` had and must keep.
        let Err(err) = read_outcome_to_reader(ReadOutcome::Missing) else {
            panic!("a missing blob must not yield a reader");
        };

        assert_eq!(*err.code(), S3ErrorCode::InternalError);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn a_fault_read_outcome_is_an_internal_error_that_hides_the_fault() {
        let Err(err) =
            read_outcome_to_reader(ReadOutcome::Fault(BackendError::InvariantViolation {
                detail: "key is not a message id this backend minted",
            }))
        else {
            panic!("a faulted blob must not yield a reader");
        };

        assert_eq!(*err.code(), S3ErrorCode::InternalError);
        // The detail is what tells an operator reading the *log* whether the
        // object was deleted or the storage is corrupt, so it must survive as
        // the error's source — and must not be the body the client reads.
        let detail = err
            .source()
            .expect("the backend fault is kept as the error source")
            .to_string();
        assert!(detail.contains("key is not a message id this backend minted"));

        let message = err.message().unwrap_or_default();
        assert!(
            !message.contains("message id") && !message.contains("invariant"),
            "the internal detail must not reach the client: {message}"
        );
    }

    fn get_req(bucket: &str, key: &str, version_id: Option<String>) -> S3Request<GetObjectInput> {
        S3Request {
            input: GetObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// A service with enough backend capacity for the ranged GET fixtures.
    async fn ranged_get_service() -> TeleS3<Memory<8, 8>> {
        let store = MetadataStore::in_memory().expect("store");
        TeleS3::init(Memory::default(), store).await.expect("init")
    }

    /// Put a known object into a fresh bucket for the ranged GET tests.
    async fn service_with_known_object(svc: &TeleS3<Memory<8, 8>>) {
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.put_object_inner(put_body_req("b", "k", Some(10), b"0123456789".to_vec()))
            .await
            .expect("put object");
    }

    /// A ranged GET sets `content_range` and returns only the requested bytes.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn ranged_get_reports_content_range_and_sliced_body() {
        let svc = ranged_get_service().await;
        service_with_known_object(&svc).await;

        let mut req = get_req("b", "k", None);
        req.input.range = Some(s3s::dto::Range::Int {
            first: 2,
            last: Some(5),
        });

        let res = svc.get_object_inner(req).await.expect("ranged get");
        assert_eq!(res.status, Some(http::StatusCode::PARTIAL_CONTENT));
        assert_eq!(
            res.output.content_range.as_deref(),
            Some("bytes 2-5/10"),
            "Content-Range must use an inclusive end and the full object size"
        );
        assert_eq!(
            res.output.accept_ranges.as_deref(),
            Some("bytes"),
            "a ranged GET advertises byte ranges"
        );
        assert_eq!(
            res.output.content_length,
            Some(4),
            "content length equals the four requested bytes"
        );

        let mut reader = res.output.body.expect("body").into_boxed_reader();
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await.expect("read body");
        assert_eq!(body, b"2345", "the body holds only the requested bytes");
    }

    /// A GET without a Range header keeps the full body and no `content_range`.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn full_get_has_no_content_range_and_returns_full_body() {
        let svc = ranged_get_service().await;
        service_with_known_object(&svc).await;

        let res = svc
            .get_object_inner(get_req("b", "k", None))
            .await
            .expect("full get");
        assert_eq!(res.status, Some(http::StatusCode::OK));
        assert_eq!(
            res.output.content_range, None,
            "a GET without a Range has no content_range"
        );
        assert_eq!(
            res.output.content_length,
            Some(10),
            "content length covers the full object"
        );

        let mut reader = res.output.body.expect("body").into_boxed_reader();
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await.expect("read body");
        assert_eq!(body, b"0123456789", "the body holds the full object");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn checksum_fields_require_checksum_mode_and_skip_ranges() {
        let svc = ranged_get_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let body = b"0123456789";
        let checksum = base64::prelude::BASE64_STANDARD.encode(crc32fast::hash(body).to_be_bytes());
        svc.put_object_inner(put_body_with_crc32_req("b", "k", body.to_vec(), &checksum))
            .await
            .expect("put object");

        let res = svc
            .get_object_inner(get_req("b", "k", None))
            .await
            .expect("get without checksum mode");
        assert_eq!(res.output.checksum_crc32, None);

        let mut req = get_req("b", "k", None);
        req.input.checksum_mode = Some(s3s::dto::ChecksumMode::from_static(
            s3s::dto::ChecksumMode::ENABLED,
        ));
        let res = svc
            .get_object_inner(req)
            .await
            .expect("get with checksum mode");
        assert_eq!(
            res.output.checksum_crc32.as_deref(),
            Some(checksum.as_str())
        );

        let res = svc
            .head_object_inner(head_req("b", "k", None))
            .await
            .expect("head without checksum mode");
        assert_eq!(res.output.checksum_crc32, None);

        let mut req = head_req("b", "k", None);
        req.input.checksum_mode = Some(s3s::dto::ChecksumMode::from_static(
            s3s::dto::ChecksumMode::ENABLED,
        ));
        let res = svc
            .head_object_inner(req)
            .await
            .expect("head with checksum mode");
        assert_eq!(
            res.output.checksum_crc32.as_deref(),
            Some(checksum.as_str())
        );

        let mut ranged = get_req("b", "k", None);
        ranged.input.checksum_mode = Some(s3s::dto::ChecksumMode::from_static(
            s3s::dto::ChecksumMode::ENABLED,
        ));
        ranged.input.range = Some(s3s::dto::Range::Int {
            first: 2,
            last: Some(5),
        });
        let res = svc
            .get_object_inner(ranged)
            .await
            .expect("ranged get with checksum mode");
        assert_eq!(res.output.checksum_crc32, None);
        assert_eq!(res.output.checksum_crc32c, None);
        assert_eq!(res.output.checksum_sha1, None);
        assert_eq!(res.output.checksum_sha256, None);
    }

    /// An unsatisfiable range still returns `InvalidRange`.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn unsatisfiable_range_returns_invalid_range() {
        let svc = ranged_get_service().await;
        service_with_known_object(&svc).await;

        let mut req = get_req("b", "k", None);
        req.input.range = Some(s3s::dto::Range::Int {
            first: 10,
            last: None,
        });

        let err = svc
            .get_object_inner(req)
            .await
            .expect_err("range past the object size must fail");
        assert_eq!(
            *err.code(),
            S3ErrorCode::InvalidRange,
            "an unsatisfiable range returns InvalidRange"
        );
    }

    fn head_req(bucket: &str, key: &str, version_id: Option<String>) -> S3Request<HeadObjectInput> {
        S3Request {
            input: HeadObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id,
                ..Default::default()
            },
            method: http::Method::HEAD,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn get_acl_req(bucket: &str, key: &str) -> S3Request<GetObjectAclInput> {
        S3Request {
            input: GetObjectAclInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}/{key}?acl").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn put_acl_req(bucket: &str, key: &str) -> S3Request<PutObjectAclInput> {
        S3Request {
            input: PutObjectAclInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                ..Default::default()
            },
            method: http::Method::PUT,
            uri: format!("/{bucket}/{key}?acl").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn get_tagging_req(
        bucket: &str,
        key: &str,
        version_id: Option<String>,
    ) -> S3Request<GetObjectTaggingInput> {
        S3Request {
            input: GetObjectTaggingInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn put_tagging_req(
        bucket: &str,
        key: &str,
        version_id: Option<String>,
    ) -> S3Request<PutObjectTaggingInput> {
        S3Request {
            input: PutObjectTaggingInput {
                bucket: bucket.to_string(),
                checksum_algorithm: None,
                content_md5: None,
                expected_bucket_owner: None,
                key: key.to_string(),
                request_payer: None,
                tagging: s3s::dto::Tagging {
                    tag_set: vec![s3s::dto::Tag {
                        key: Some("t".to_string()),
                        value: Some("1".to_string()),
                    }],
                },
                version_id,
            },
            method: http::Method::PUT,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn delete_tagging_req(
        bucket: &str,
        key: &str,
        version_id: Option<String>,
    ) -> S3Request<DeleteObjectTaggingInput> {
        S3Request {
            input: DeleteObjectTaggingInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id,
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

    fn delete_objects_req(bucket: &str, keys: Vec<&str>) -> S3Request<DeleteObjectsInput> {
        S3Request {
            input: DeleteObjectsInput {
                bucket: bucket.to_string(),
                bypass_governance_retention: None,
                checksum_algorithm: None,
                delete: s3s::dto::Delete {
                    objects: keys
                        .into_iter()
                        .map(|key| s3s::dto::ObjectIdentifier {
                            e_tag: None,
                            key: key.to_string(),
                            last_modified_time: None,
                            size: None,
                            version_id: None,
                        })
                        .collect(),
                    quiet: None,
                },
                expected_bucket_owner: None,
                mfa: None,
                request_payer: None,
            },
            method: http::Method::POST,
            uri: format!("/{bucket}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    async fn versioned_bucket_with_marker(svc: &TeleS3<Memory<1, 1>>) -> String {
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        svc.repo
            .cas_put_object(
                "b".into(),
                "k".into(),
                ObjectWrite {
                    size: 0,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: serde_json::json!({"item": []}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("put object");

        let (marker, is_marker) = svc
            .repo
            .delete_object_versioned("b", "k", None)
            .await
            .expect("delete object");
        assert!(is_marker, "delete should create a marker");
        marker.expect("marker model").version_id
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn get_on_delete_marker_reports_marker_headers() {
        let svc = test_service().await;
        let marker_vid = versioned_bucket_with_marker(&svc).await;

        let err = svc
            .get_object_inner(get_req("b", "k", None))
            .await
            .expect_err("get on marker should fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);

        // s3s renders S3Error headers on the wire; take_headers is
        // crate-private to s3s, so assert through the Debug rendering.
        let debug = format!("{err:?}");
        assert!(
            debug.contains("x-amz-delete-marker"),
            "missing delete-marker header: {debug}"
        );
        assert!(
            debug.contains(&marker_vid),
            "missing marker version id: {debug}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn head_on_delete_marker_reports_marker_headers() {
        let svc = test_service().await;
        let marker_vid = versioned_bucket_with_marker(&svc).await;

        let err = svc
            .head_object_inner(head_req("b", "k", None))
            .await
            .expect_err("head on marker should fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);

        let debug = format!("{err:?}");
        assert!(
            debug.contains("x-amz-delete-marker"),
            "missing delete-marker header: {debug}"
        );
        assert!(
            debug.contains(&marker_vid),
            "missing marker version id: {debug}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn version_addressed_marker_read_reports_marker_headers() {
        let svc = test_service().await;
        let marker_vid = versioned_bucket_with_marker(&svc).await;

        let err = svc
            .get_object_inner(get_req("b", "k", Some(marker_vid.clone())))
            .await
            .expect_err("versioned marker read should fail");
        assert_eq!(*err.code(), S3ErrorCode::MethodNotAllowed);

        let debug = format!("{err:?}");
        assert!(
            debug.contains("x-amz-delete-marker"),
            "missing delete-marker header: {debug}"
        );
        assert!(
            debug.contains(&marker_vid),
            "missing marker version id: {debug}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn acl_and_tagging_reject_delete_marker_targets() {
        let svc = test_service().await;
        let marker_vid = versioned_bucket_with_marker(&svc).await;
        let marker_before = svc
            .repo
            .get_object_version("b", "k", &marker_vid)
            .await
            .expect("marker row");

        let mut acl_latest_get = get_acl_req("b", "k");
        acl_latest_get.input.version_id = None;
        let mut acl_latest_put = put_acl_req("b", "k");
        acl_latest_put.input.version_id = None;
        for err in [
            svc.get_object_acl_inner(acl_latest_get)
                .await
                .expect_err("latest marker get acl"),
            svc.put_object_acl_inner(acl_latest_put)
                .await
                .expect_err("latest marker put acl"),
            svc.get_object_tagging_inner(get_tagging_req("b", "k", None))
                .await
                .expect_err("latest marker get tagging"),
            svc.put_object_tagging_inner(put_tagging_req("b", "k", None))
                .await
                .expect_err("latest marker put tagging"),
            svc.delete_object_tagging_inner(delete_tagging_req("b", "k", None))
                .await
                .expect_err("latest marker delete tagging"),
        ] {
            assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);
            let debug = format!("{err:?}");
            assert!(debug.contains("x-amz-delete-marker"), "{debug}");
            assert!(debug.contains(&marker_vid), "{debug}");
        }

        let mut acl_versioned_get = get_acl_req("b", "k");
        acl_versioned_get.input.version_id = Some(marker_vid.clone());
        let mut acl_versioned_put = put_acl_req("b", "k");
        acl_versioned_put.input.version_id = Some(marker_vid.clone());
        for err in [
            svc.get_object_acl_inner(acl_versioned_get)
                .await
                .expect_err("versioned marker get acl"),
            svc.put_object_acl_inner(acl_versioned_put)
                .await
                .expect_err("versioned marker put acl"),
            svc.get_object_tagging_inner(get_tagging_req("b", "k", Some(marker_vid.clone())))
                .await
                .expect_err("versioned marker get tagging"),
            svc.put_object_tagging_inner(put_tagging_req("b", "k", Some(marker_vid.clone())))
                .await
                .expect_err("versioned marker put tagging"),
            svc.delete_object_tagging_inner(delete_tagging_req("b", "k", Some(marker_vid.clone())))
                .await
                .expect_err("versioned marker delete tagging"),
        ] {
            assert_eq!(*err.code(), S3ErrorCode::MethodNotAllowed);
            let debug = format!("{err:?}");
            assert!(debug.contains("x-amz-delete-marker"), "{debug}");
            assert!(debug.contains(&marker_vid), "{debug}");
        }

        let marker_after = svc
            .repo
            .get_object_version("b", "k", &marker_vid)
            .await
            .expect("marker row after rejected tagging");
        assert!(marker_after.is_delete_marker);
        assert_eq!(marker_after.tags, marker_before.tags);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn missing_key_has_no_delete_marker_headers() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let err = svc
            .get_object_inner(get_req("b", "missing", None))
            .await
            .expect_err("get on missing key should fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);

        let debug = format!("{err:?}");
        assert!(
            !debug.contains("x-amz-delete-marker"),
            "plain missing key must not claim a marker: {debug}"
        );
    }

    fn delete_req(
        bucket: &str,
        key: &str,
        version_id: Option<String>,
    ) -> S3Request<DeleteObjectInput> {
        S3Request {
            input: DeleteObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id,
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
    async fn delete_explicit_marker_reports_marker_and_unknown_versions_are_idempotent() {
        let svc = test_service().await;
        let marker_vid = versioned_bucket_with_marker(&svc).await;
        let res = svc
            .delete_object_inner(delete_req("b", "k", Some(marker_vid.clone())))
            .await
            .expect("delete marker version");
        assert_eq!(res.status, Some(http::StatusCode::NO_CONTENT));
        assert_eq!(res.output.delete_marker, Some(true));
        assert_eq!(res.output.version_id.as_deref(), Some(marker_vid.as_str()));
        let restored = svc
            .repo
            .get_object("b", "k")
            .await
            .expect("promoted object");
        assert!(!restored.is_delete_marker);

        let res = svc
            .delete_object_inner(delete_req("b", "k", Some("missing".into())))
            .await
            .expect("unknown version id is idempotent");
        assert_eq!(res.output.delete_marker, None);
        assert_eq!(res.output.version_id.as_deref(), Some("missing"));

        let missing = svc
            .delete_object_inner(delete_req("missing-bucket", "k", Some("v1".into())))
            .await
            .expect_err("missing bucket must fail");
        assert_eq!(*missing.code(), S3ErrorCode::NoSuchBucket);

        svc.repo
            .create_bucket("plain".into(), None)
            .await
            .expect("create unversioned bucket");
        let res = svc
            .delete_object_inner(delete_req("plain", "missing-key", None))
            .await
            .expect("missing key is idempotent");
        assert_eq!(res.status, Some(http::StatusCode::NO_CONTENT));
        assert_eq!(res.output.delete_marker, None);
    }

    fn list_req(bucket: &str, max_keys: Option<i32>) -> S3Request<ListObjectsInput> {
        S3Request {
            input: ListObjectsInput {
                bucket: bucket.to_string(),
                max_keys,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn list_v2_req(bucket: &str, max_keys: Option<i32>) -> S3Request<ListObjectsV2Input> {
        S3Request {
            input: ListObjectsV2Input {
                bucket: bucket.to_string(),
                max_keys,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn list_versions_req(
        bucket: &str,
        max_keys: Option<i32>,
    ) -> S3Request<ListObjectVersionsInput> {
        S3Request {
            input: ListObjectVersionsInput {
                bucket: bucket.to_string(),
                max_keys,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn list_versions_paged_req(
        bucket: &str,
        max_keys: i32,
        delimiter: Option<&str>,
        key_marker: Option<String>,
        version_id_marker: Option<String>,
    ) -> S3Request<ListObjectVersionsInput> {
        S3Request {
            input: ListObjectVersionsInput {
                bucket: bucket.to_string(),
                max_keys: Some(max_keys),
                delimiter: delimiter.map(str::to_string),
                key_marker,
                version_id_marker,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: format!("/{bucket}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// Make every bucket lookup fail while leaving object reads working.
    async fn break_versioning_lookup(svc: &TeleS3<Memory<1, 1>>) {
        svc.repo.redb_store().set_fault(Fault::BucketRead, true);
    }

    /// A versioning lookup that fails must surface, not read as "unversioned".
    ///
    /// Before the fix each of these five sites did `.unwrap_or(None)`. A broken versioning query was indistinguishable from a genuinely unversioned bucket. On the destructive paths (bulk delete, tagging write) that meant silently discarding versions.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn versioned_read_paths_propagate_versioning_lookup_failure() {
        let svc = test_service().await;
        seed_versions(&svc, &["k"]).await;
        break_versioning_lookup(&svc).await;

        let err = svc
            .get_object_inner(get_req("b", "k", None))
            .await
            .expect_err("get must not swallow a failed versioning lookup");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        let err = svc
            .head_object_inner(head_req("b", "k", None))
            .await
            .expect_err("head must not swallow a failed versioning lookup");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        let err = svc
            .get_object_tagging_inner(get_tagging_req("b", "k", None))
            .await
            .expect_err("get tagging must not swallow a failed versioning lookup");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
    }

    /// The destructive sites: a failed versioning lookup must abort the whole request rather than fall through to the non-versioned path.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn destructive_paths_fail_closed_on_versioning_lookup_failure() {
        let svc = test_service().await;
        seed_versions(&svc, &["k"]).await;
        break_versioning_lookup(&svc).await;

        let err = svc
            .delete_objects_inner(delete_objects_req("b", vec!["k"]))
            .await
            .expect_err("bulk delete must not fall through to the unversioned path");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        let err = svc
            .put_object_tagging_inner(put_tagging_req("b", "k", None))
            .await
            .expect_err("tagging write must not swallow a failed versioning lookup");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        let err = svc
            .delete_object_tagging_inner(delete_tagging_req("b", "k", None))
            .await
            .expect_err("tagging delete must not swallow a failed versioning lookup");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
    }

    /// The unversioned case must keep answering `Ok(None)`. The fix changes error handling only. It never changes a bucket that genuinely has no versioning.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn unversioned_bucket_still_reports_no_version_id() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .cas_put_object(
                "b".into(),
                "k".into(),
                super::super::repo::ObjectWrite {
                    size: 0,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: serde_json::json!({"item": []}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("put object");

        let res = svc
            .head_object_inner(head_req("b", "k", None))
            .await
            .expect("unversioned head must succeed");
        assert_eq!(res.output.version_id, None);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn tagging_reports_the_affected_version_and_rejects_invalid_tags() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("plain".into(), None)
            .await
            .expect("create unversioned bucket");
        svc.put_object_inner(put_body_req("plain", "k", Some(1), b"a".to_vec()))
            .await
            .expect("put unversioned");
        let res = svc
            .put_object_tagging_inner(put_tagging_req("plain", "k", None))
            .await
            .expect("put unversioned tags");
        assert_eq!(res.output.version_id, None);
        let res = svc
            .delete_object_tagging_inner(delete_tagging_req("plain", "k", None))
            .await
            .expect("delete unversioned tags");
        assert_eq!(res.output.version_id, None);
        assert_eq!(res.status, Some(http::StatusCode::NO_CONTENT));

        let mut invalid = put_tagging_req("plain", "k", None);
        invalid.input.tagging.tag_set = (0..11)
            .map(|i| s3s::dto::Tag {
                key: Some(format!("k{i}")),
                value: Some("v".into()),
            })
            .collect();
        let err = svc
            .put_object_tagging_inner(invalid)
            .await
            .expect_err("11 request tags must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let mut invalid_header = put_body_req("plain", "header", Some(1), b"a".to_vec());
        invalid_header.input.tagging = Some("k=v&k=other".into());
        let err = svc
            .put_object_inner(invalid_header)
            .await
            .expect_err("duplicate header tags must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);

        svc.repo
            .create_bucket("vers".into(), None)
            .await
            .expect("create versioned bucket");
        svc.repo
            .put_bucket_versioning("vers", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        svc.put_object_inner(put_body_req("vers", "k", Some(1), b"a".to_vec()))
            .await
            .expect("put numbered");
        let numbered = svc
            .repo
            .latest_version_id("vers", "k")
            .await
            .expect("lookup version")
            .expect("numbered version");
        let res = svc
            .put_object_tagging_inner(put_tagging_req("vers", "k", None))
            .await
            .expect("put latest tags");
        assert_eq!(res.output.version_id.as_deref(), Some(numbered.as_str()));
        let res = svc
            .put_object_tagging_inner(put_tagging_req("vers", "k", Some(numbered.clone())))
            .await
            .expect("put explicit tags");
        assert_eq!(res.output.version_id.as_deref(), Some(numbered.as_str()));

        svc.repo
            .put_bucket_versioning("vers", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        svc.put_object_inner(put_body_req("vers", "k", Some(1), b"b".to_vec()))
            .await
            .expect("put null version");
        let res = svc
            .put_object_tagging_inner(put_tagging_req("vers", "k", None))
            .await
            .expect("put null tags");
        assert_eq!(res.output.version_id.as_deref(), Some("null"));
        let res = svc
            .delete_object_tagging_inner(delete_tagging_req("vers", "k", Some(numbered.clone())))
            .await
            .expect("delete explicit tags");
        assert_eq!(res.output.version_id.as_deref(), Some(numbered.as_str()));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn bulk_delete_reports_created_and_removed_delete_markers() {
        let svc = test_service().await;
        seed_versions(&svc, &["k"]).await;

        let res = svc
            .delete_objects_inner(delete_objects_req("b", vec!["k"]))
            .await
            .expect("bulk delete");
        let deleted = res.output.deleted.unwrap_or_default();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].key.as_deref(), Some("k"));
        assert_eq!(deleted[0].delete_marker, Some(true));
        assert_eq!(deleted[0].version_id, None);
        let marker_id = deleted[0]
            .delete_marker_version_id
            .clone()
            .expect("created marker version id");
        let marker = svc
            .repo
            .get_object_version("b", "k", &marker_id)
            .await
            .expect("latest marker");
        assert!(marker.is_delete_marker);
        assert_eq!(marker.version_id, marker_id);

        let mut req = delete_objects_req("b", vec!["k"]);
        req.input.delete.objects[0].version_id = Some(marker_id.clone());
        let res = svc
            .delete_objects_inner(req)
            .await
            .expect("bulk delete marker");
        let deleted = res.output.deleted.unwrap_or_default();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].version_id.as_deref(), Some(marker_id.as_str()));
        assert_eq!(deleted[0].delete_marker, Some(true));
        assert_eq!(
            deleted[0].delete_marker_version_id.as_deref(),
            Some(marker_id.as_str())
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn bulk_delete_reports_suspended_explicit_version_id() {
        let svc = test_service().await;
        seed_versions(&svc, &["k"]).await;
        let numbered = svc
            .repo
            .get_object("b", "k")
            .await
            .expect("versioned object")
            .version_id;
        svc.repo
            .put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");

        let mut req = delete_objects_req("b", vec!["k"]);
        req.input.delete.objects[0].version_id = Some(numbered.clone());
        let res = svc
            .delete_objects_inner(req)
            .await
            .expect("bulk delete numbered version");
        let deleted = res.output.deleted.unwrap_or_default();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].key.as_deref(), Some("k"));
        assert_eq!(deleted[0].version_id.as_deref(), Some(numbered.as_str()));
        assert_eq!(deleted[0].delete_marker, None);
        assert_eq!(deleted[0].delete_marker_version_id, None);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn bulk_delete_releases_the_blob_from_the_deleted_null_row() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        svc.put_object_inner(put_body_req("b", "k", Some(1), b"a".to_vec()))
            .await
            .expect("put object");
        let blob_id = object_blob_id(&svc, "k").await;

        let res = svc
            .delete_objects_inner(delete_objects_req("b", vec!["k"]))
            .await
            .expect("bulk delete");
        assert_eq!(res.output.errors.unwrap_or_default().len(), 0);
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("blob refs"),
            0,
            "the deleted null row must release its blob"
        );
    }

    /// Bulk delete reports corrupt metadata. The delete skips that row. The delete still removes valid keys.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn bulk_delete_reports_corrupt_metadata_and_keeps_blob_reference() {
        let store = MetadataStore::in_memory().expect("store");
        let svc: TeleS3<Memory<8, 8>> = TeleS3::init(Memory::default(), store).await.expect("init");
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        for key in ["bad", "good"] {
            svc.put_object_inner(put_body_req("b", key, Some(1), b"a".to_vec()))
                .await
                .expect("put object");
        }

        let bad_row = svc.repo.get_object("b", "bad").await.expect("bad row");
        let bad_metadata: Metadata =
            serde_json::from_value(bad_row.content.clone()).expect("valid metadata");
        let bad_blob_id = bad_metadata.item[0].id.clone();
        let good_row = svc.repo.get_object("b", "good").await.expect("good row");
        let good_metadata: Metadata =
            serde_json::from_value(good_row.content.clone()).expect("valid metadata");
        let good_blob_id = good_metadata.item[0].id.clone();

        svc.repo
            .upsert_object(
                "b".into(),
                "bad".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: bad_row.etag.clone(),
                    content: serde_json::json!({"item": "not a list"}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
            )
            .await
            .expect("corrupt metadata");

        let res = svc
            .delete_objects_inner(delete_objects_req("b", vec!["bad", "good"]))
            .await
            .expect("bulk delete");

        let errors = res.output.errors.unwrap_or_default();
        assert_eq!(errors.len(), 1, "one error for the corrupt key: {errors:?}");
        assert_eq!(errors[0].key.as_deref(), Some("bad"));
        assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
        let deleted = res.output.deleted.unwrap_or_default();
        assert_eq!(deleted.len(), 1, "the valid key is deleted: {deleted:?}");
        assert_eq!(deleted[0].key.as_deref(), Some("good"));
        assert_eq!(
            svc.repo
                .blob_ref_count(&bad_blob_id)
                .await
                .expect("ref count"),
            1,
            "the corrupt object keeps its blob reference"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&good_blob_id)
                .await
                .expect("ref count"),
            0,
            "the valid object releases its blob reference"
        );
        let stored = svc
            .repo
            .get_object("b", "bad")
            .await
            .expect("the corrupt row stays stored");
        assert_eq!(stored.content, serde_json::json!({"item": "not a list"}));
    }

    /// Bulk delete reports corrupt metadata on a version. The version stays stored.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn bulk_delete_reports_corrupt_metadata_on_a_version() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        svc.put_object_inner(put_body_req("b", "k", Some(1), b"a".to_vec()))
            .await
            .expect("put object");

        let version_id = svc
            .repo
            .latest_version_id("b", "k")
            .await
            .expect("version lookup")
            .expect("version id");
        let row = svc
            .repo
            .get_object_version("b", "k", &version_id)
            .await
            .expect("original row");
        let metadata: Metadata =
            serde_json::from_value(row.content.clone()).expect("valid metadata");
        let blob_id = metadata.item[0].id.clone();

        let (corrupt_version, _, _, _) = svc
            .repo
            .upsert_object(
                "b".into(),
                "k".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: row.etag.clone(),
                    content: serde_json::json!({"item": 7}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
            )
            .await
            .expect("corrupt metadata");

        let mut req = delete_objects_req("b", vec!["k"]);
        req.input.delete.objects[0].version_id = Some(corrupt_version.clone());

        let res = svc.delete_objects_inner(req).await.expect("bulk delete");
        let errors = res.output.errors.unwrap_or_default();
        assert_eq!(
            errors.len(),
            1,
            "one error for the corrupt version: {errors:?}"
        );
        assert_eq!(errors[0].key.as_deref(), Some("k"));
        assert_eq!(
            errors[0].version_id.as_deref(),
            Some(corrupt_version.as_str())
        );
        assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
        assert_eq!(
            res.output.deleted.unwrap_or_default(),
            [] as [s3s::dto::DeletedObject; 0]
        );
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "the version keeps its blob reference"
        );
        svc.repo
            .get_object_version("b", "k", &corrupt_version)
            .await
            .expect("the corrupt version stays stored");
    }

    /// Seed a versioned bucket with one version per key.
    async fn seed_versions(svc: &TeleS3<Memory<1, 1>>, keys: &[&str]) {
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        for key in keys {
            svc.repo
                .cas_put_object(
                    "b".into(),
                    (*key).to_string(),
                    super::super::repo::ObjectWrite {
                        size: 1,
                        content_type: None,
                        etag: Some(format!("etag-{key}")),
                        content: serde_json::json!({"item": []}),
                        user_metadata: serde_json::json!({}),
                        checksums: serde_json::json!({}),
                        tags: serde_json::json!([]),
                    },
                    super::super::repo::PutCondition::None,
                )
                .await
                .unwrap_or_else(|e| panic!("put {key}: {e:?}"));
        }
    }

    /// One page of `list_object_versions_inner` reduced to the fields a delimiter-aware client actually reads.
    #[derive(Debug, PartialEq, Eq)]
    struct Page {
        prefixes: Vec<String>,
        keys: Vec<String>,
        is_truncated: Option<bool>,
        next_key_marker: Option<String>,
        next_version_id_marker: Option<String>,
    }

    async fn versions_page(
        svc: &TeleS3<Memory<1, 1>>,
        max_keys: i32,
        delimiter: Option<&str>,
        key_marker: Option<String>,
        version_id_marker: Option<String>,
    ) -> Page {
        let res = svc
            .list_object_versions_inner(list_versions_paged_req(
                "b",
                max_keys,
                delimiter,
                key_marker,
                version_id_marker,
            ))
            .await
            .expect("list versions");
        let out = res.output;
        Page {
            prefixes: out
                .common_prefixes
                .unwrap_or_default()
                .into_iter()
                .map(|p| p.prefix.expect("prefix"))
                .collect(),
            keys: out
                .versions
                .unwrap_or_default()
                .into_iter()
                .map(|v| v.key.expect("key"))
                .collect(),
            is_truncated: out.is_truncated,
            next_key_marker: out.next_key_marker,
            next_version_id_marker: out.next_version_id_marker,
        }
    }

    /// Walk every page of a listing, following the continuation markers.
    async fn walk_versions(
        svc: &TeleS3<Memory<1, 1>>,
        max_keys: i32,
        delimiter: Option<&str>,
    ) -> Vec<Page> {
        let mut pages = Vec::new();
        let (mut km, mut vid) = (None, None);
        loop {
            let page = versions_page(svc, max_keys, delimiter, km.clone(), vid.clone()).await;
            let truncated = page.is_truncated == Some(true);
            pages.push(page);
            if !truncated {
                return pages;
            }
            assert!(
                pages.len() < 10,
                "continuation markers must advance; walk did not terminate"
            );
            km = pages.last().and_then(|p| p.next_key_marker.clone());
            vid = pages.last().and_then(|p| p.next_version_id_marker.clone());
        }
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn delimiter_rollup_counts_logical_entries_before_truncation() {
        let svc = test_service().await;
        seed_versions(&svc, &["a/1", "a/2", "b/1"]).await;

        // The unbounded baseline: every key fits in one page.
        let whole = versions_page(&svc, 1000, Some("/"), None, None).await;
        assert_eq!(whole.prefixes, ["a/", "b/"]);
        assert_eq!(whole.keys, [] as [std::string::String; 0]);
        assert_eq!(whole.is_truncated, Some(false));

        // Paged below the result set: each prefix counts as one entry and
        // appears once across the walk.
        let paged = walk_versions(&svc, 1, Some("/")).await;
        assert_eq!(
            paged.len(),
            2,
            "two logical entries must take two pages: {paged:?}"
        );
        assert_eq!(paged[0].prefixes, ["a/"]);
        assert_eq!(paged[1].prefixes, ["b/"]);
        assert_eq!(paged[1].is_truncated, Some(false));
        assert_eq!(paged[0].is_truncated, Some(true));
        assert!(paged[0].next_key_marker.is_some());
        assert!(paged[0].next_version_id_marker.is_some());
        assert_eq!(paged[1].next_key_marker, None);
        assert_eq!(paged[1].next_version_id_marker, None);

        // Flat (no delimiter) walk: every key exactly once, in order.
        let flat = walk_versions(&svc, 1, None).await;
        assert_eq!(
            flat.iter().map(|p| p.keys.clone()).collect::<Vec<_>>(),
            [["a/1"], ["a/2"], ["b/1"]]
        );
        assert!(
            flat.iter().all(|p| p.prefixes.is_empty()),
            "no delimiter must mean no rollup: {flat:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn version_delimiter_max_keys_counts_logical_entries() {
        let svc = test_service().await;
        seed_versions(&svc, &["a/1", "a/2", "b"]).await;
        svc.repo
            .cas_put_object(
                "b".into(),
                "a/1".into(),
                super::super::repo::ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("etag-a/1-second".into()),
                    content: serde_json::json!({"item": []}),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("seed second version");

        let page = versions_page(&svc, 2, Some("/"), None, None).await;
        assert_eq!(page.prefixes, ["a/"]);
        assert_eq!(page.keys, ["b"]);
        assert_eq!(page.is_truncated, Some(false));
        assert_eq!(page.next_key_marker, None);
        assert_eq!(page.next_version_id_marker, None);

        let pages = walk_versions(&svc, 1, Some("/")).await;
        assert_eq!(pages.len(), 2, "{pages:?}");
        assert_eq!(pages[0].prefixes, ["a/"]);
        assert!(pages[0].keys.is_empty());
        assert_eq!(pages[0].is_truncated, Some(true));
        assert_eq!(pages[1].prefixes, [] as [std::string::String; 0]);
        assert_eq!(pages[1].keys, ["b"]);
        assert_eq!(pages[1].is_truncated, Some(false));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn version_pages_cover_every_row_exactly_once() {
        let svc = test_service().await;
        seed_versions(&svc, &["a/1", "a/2", "a/3", "b/1", "b/2", "c/1"]).await;

        let flat = walk_versions(&svc, 2, None).await;
        assert_eq!(
            flat.iter().flat_map(|p| p.keys.clone()).collect::<Vec<_>>(),
            ["a/1", "a/2", "a/3", "b/1", "b/2", "c/1"],
            "page-bounded listings must neither skip nor repeat a key"
        );
        assert_eq!(flat.last().expect("last page").is_truncated, Some(false));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn version_max_keys_of_one_pages_a_single_key() {
        let svc = test_service().await;
        seed_versions(&svc, &["a/1", "b/1"]).await;

        let page = versions_page(&svc, 1, None, None, None).await;
        assert_eq!(page.keys, ["a/1"]);
        assert_eq!(page.is_truncated, Some(true));
        assert_eq!(page.next_key_marker.as_deref(), Some("a/1"));
        assert!(page.next_version_id_marker.is_some());
    }

    fn put_req(bucket: &str, key: &str, content_length: Option<i64>) -> S3Request<PutObjectInput> {
        put_body_req(bucket, key, content_length, Vec::new())
    }

    /// A `PutObject` carrying `body`. The write reaches the backend. A zero-length body never calls it.
    fn put_body_req(
        bucket: &str,
        key: &str,
        content_length: Option<i64>,
        body: Vec<u8>,
    ) -> S3Request<PutObjectInput> {
        S3Request {
            input: PutObjectInput {
                bucket: bucket.to_string(),
                key: key.to_string(),
                content_length,
                body: Some(StreamingBlob::from_bytes(bytes::Bytes::from(body))),
                ..Default::default()
            },
            method: http::Method::PUT,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// A `PutObject` carrying `body` and a client `x-amz-checksum-crc32`.
    fn put_body_with_crc32_req(
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        checksum_crc32: &str,
    ) -> S3Request<PutObjectInput> {
        let mut req = put_body_req(bucket, key, Some(body.len() as i64), body);
        req.input.checksum_crc32 = Some(checksum_crc32.to_string());
        req
    }

    /// Make every update of a publish intent fail.
    async fn refuse_publish_intent_updates(svc: &TeleS3<impl Backend>) {
        svc.repo
            .redb_store()
            .set_fault(Fault::PublishIntentUpdate, true);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_successful_write_records_and_resolves_a_publish_intent() {
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        svc.put_object_inner(put_body_req("b", "k", Some(3), b"abc".to_vec()))
            .await
            .expect("put");

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "exactly one intent per write: {rows:?}");

        let row = &rows[0];
        assert_eq!(row.bucket_id, "b");
        assert_eq!(row.object_id, "k");
        assert_eq!(row.size, 3);
        assert!(
            row.resolved_at.is_some(),
            "a confirmed publish must resolve its intent: {row:?}"
        );
        assert!(
            row.blob_id.is_some(),
            "a resolved intent records the backend key: {row:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_failed_write_leaves_its_publish_intent_pending() {
        // The load-bearing assertion of this scope: a publish that may have
        // happened and returned no key is found by nothing else, so a failed
        // write must not clear the only record of it. A reconciler that finds
        // no pending intent has nothing to repair.
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.backend.fail_writes(true);

        svc.put_object_inner(put_body_req("b", "k", Some(3), b"abc".to_vec()))
            .await
            .expect_err("a refused write must fail the request");

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "the intent outlives the failure: {rows:?}");

        let row = &rows[0];
        assert!(
            row.resolved_at.is_none(),
            "a failed write must leave the intent pending: {row:?}"
        );
        assert!(
            row.blob_id.is_none(),
            "no key was returned, so none can be recorded: {row:?}"
        );
        assert_eq!(row.bucket_id, "b");
        assert_eq!(row.object_id, "k");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_failed_intent_resolve_does_not_publish_the_object() {
        // The resolve is part of the publish transaction. If it fails, the
        // object must not commit while its intent stays pending: the reclaim
        // pass would later delete the bytes of a live object.
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        refuse_publish_intent_updates(&svc).await;

        let err = svc
            .put_object_inner(put_body_req("b", "k", Some(3), b"abc".to_vec()))
            .await
            .expect_err("a failed resolve must fail the write");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        assert!(
            !svc.repo.object_exists("b", "k").await.expect("exists"),
            "the failed resolve must roll back the object row"
        );
        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "the intent row must survive: {rows:?}");
        assert!(
            rows[0].resolved_at.is_none(),
            "a failed resolve must leave the intent pending: {rows:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_checksum_failure_keeps_the_intent_when_the_backend_delete_fails() {
        // A failed delete leaves bytes with no metadata row. The pending
        // intent is then the only record that can lead the reclaim pass back
        // to them, so it must not be cleared.
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.backend.fail_deletes(true);

        let err = svc
            .put_object_inner(put_body_with_crc32_req(
                "b",
                "k",
                b"abc".to_vec(),
                "AAAAAA==",
            ))
            .await
            .expect_err("a mismatching checksum must fail the write");
        assert_eq!(*err.code(), S3ErrorCode::BadDigest);

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "the intent row must survive: {rows:?}");
        assert!(
            rows[0].resolved_at.is_none(),
            "a failed delete must keep the intent pending: {rows:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn an_invalid_content_md5_keeps_the_intent_when_the_backend_delete_fails() {
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.backend.fail_deletes(true);

        let mut req = put_body_req("b", "k", Some(3), b"abc".to_vec());
        req.input.content_md5 = Some("not base64!".into());

        let err = svc
            .put_object_inner(req)
            .await
            .expect_err("an undecodable content-md5 must fail the write");
        assert_eq!(*err.code(), S3ErrorCode::InvalidDigest);

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "the intent row must survive: {rows:?}");
        assert!(
            rows[0].resolved_at.is_none(),
            "a failed delete must keep the intent pending: {rows:?}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_checksum_failure_clears_the_intent_after_the_backend_delete() {
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let err = svc
            .put_object_inner(put_body_with_crc32_req(
                "b",
                "k",
                b"abc".to_vec(),
                "AAAAAA==",
            ))
            .await
            .expect_err("a mismatching checksum must fail the write");
        assert_eq!(*err.code(), S3ErrorCode::BadDigest);

        assert!(
            intents(&svc).await.is_empty(),
            "a confirmed delete settles the publish, so no intent must remain"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_zero_size_write_records_no_intent() {
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        svc.put_object_inner(put_req("b", "k", Some(0)))
            .await
            .expect("put an empty object");

        assert!(
            intents(&svc).await.is_empty(),
            "an empty body never calls the backend, so it has no publish to record"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn put_object_missing_bucket_fails_before_backend_write() {
        let svc = flaky_write_service().await;
        svc.backend.fail_writes(true);

        let err = svc
            .put_object_inner(put_body_req("missing", "k", Some(3), b"abc".to_vec()))
            .await
            .expect_err("missing bucket must fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        assert!(
            intents(&svc).await.is_empty(),
            "a missing bucket must not record a publish intent"
        );

        svc.backend.fail_writes(false);
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.put_object_inner(put_body_req("b", "k", Some(3), b"abc".to_vec()))
            .await
            .expect("existing bucket write succeeds");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_publish_id_carries_no_user_data() {
        // The identifier is published under in the backend, so it must never
        // embed the bucket or key the object was written for.
        let svc = flaky_write_service().await;
        svc.repo
            .create_bucket("customer-private".into(), None)
            .await
            .expect("create bucket");

        svc.put_object_inner(put_body_req(
            "customer-private",
            "invoices/q3.pdf",
            Some(3),
            b"abc".to_vec(),
        ))
        .await
        .expect("put");

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1);

        let publish_id = &rows[0].publish_id;
        assert!(
            !publish_id.contains("customer-private"),
            "the publish identifier leaks the bucket: {publish_id}"
        );
        assert!(
            !publish_id.contains("invoices/q3.pdf"),
            "the publish identifier leaks the key: {publish_id}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn negative_max_keys_is_invalid_argument() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let err = svc
            .list_objects_inner(list_req("b", Some(-1)))
            .await
            .expect_err("negative max-keys must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let err = svc
            .list_objects_v2_inner(list_v2_req("b", Some(-1)))
            .await
            .expect_err("negative max-keys must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let err = svc
            .list_object_versions_inner(list_versions_req("b", Some(-1)))
            .await
            .expect_err("negative max-keys must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn max_keys_above_ceiling_is_clamped() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let res = svc
            .list_objects_inner(list_req("b", Some(5000)))
            .await
            .expect("oversized max-keys must be clamped, not rejected");
        assert_eq!(res.output.max_keys, Some(1000));

        let res = svc
            .list_objects_v2_inner(list_v2_req("b", Some(5000)))
            .await
            .expect("oversized max-keys must be clamped, not rejected");
        assert_eq!(res.output.max_keys, Some(1000));

        let res = svc
            .list_object_versions_inner(list_versions_req("b", Some(5000)))
            .await
            .expect("oversized max-keys must be clamped, not rejected");
        assert_eq!(res.output.max_keys, Some(1000));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn listing_query_parameters_are_validated() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        for (uri, check) in [
            ("/b?unknown=1", 0usize),
            ("/b?max-keys=1&max-keys=2", 0),
            ("/b?max-keys=abc", 0),
            ("/b?max-keys=-1", 0),
            ("/b?encoding-type=xml", 0),
        ] {
            let mut req = list_req("b", None);
            req.uri = uri.parse().expect("uri");
            let err = svc
                .list_objects_inner(req)
                .await
                .expect_err("invalid list query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{check}: {uri}");
        }

        let mut v2 = list_v2_req("b", None);
        v2.uri = "/b?list-type=1".parse().expect("uri");
        let err = svc
            .list_objects_v2_inner(v2)
            .await
            .expect_err("wrong list-type must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let mut versions = list_versions_req("b", None);
        versions.uri = "/b?versions&encoding-type=xml".parse().expect("uri");
        let err = svc
            .list_object_versions_inner(versions)
            .await
            .expect_err("invalid versions encoding type must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let mut ok = list_v2_req("b", Some(10));
        ok.uri = "/b?list-type=2&max-keys=10&encoding-type=u%72l&x-id=ListObjectsV2"
            .parse()
            .expect("uri");
        svc.list_objects_v2_inner(ok)
            .await
            .expect("valid list query succeeds");

        let mut encoded_key = list_req("b", None);
        encoded_key.uri = "/b?encoding%2Dtype=url".parse().expect("uri");
        svc.list_objects_inner(encoded_key)
            .await
            .expect("encoded query key succeeds");

        for uri in [
            "/b?encoding-type=%",
            "/b?encoding-type=%4",
            "/b?encoding-type=%ZZ",
            "/b?prefix=abc%",
            "/b?prefix=abc%4",
            "/b?encoding-type=url&encoding-type=u%72l",
            "/b?unknown%20key=1",
        ] {
            let mut req = list_req("b", None);
            req.uri = uri.parse().expect("uri");
            let err = svc
                .list_objects_inner(req)
                .await
                .expect_err("malformed or duplicate decoded query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{uri}");
        }
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn listing_a_missing_bucket_returns_no_such_bucket() {
        let svc = test_service().await;

        let err = svc
            .list_objects_inner(list_req("missing", None))
            .await
            .expect_err("a missing bucket must fail ListObjects");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);

        let err = svc
            .list_objects_v2_inner(list_v2_req("missing", None))
            .await
            .expect_err("a missing bucket must fail ListObjectsV2");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);

        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let res = svc
            .list_objects_inner(list_req("b", None))
            .await
            .expect("an existing bucket must list");
        assert_eq!(res.output.contents.unwrap_or_default().len(), 0);
        let res = svc
            .list_objects_v2_inner(list_v2_req("b", None))
            .await
            .expect("an existing bucket must list");
        assert_eq!(res.output.contents.unwrap_or_default().len(), 0);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn object_actions_on_missing_bucket_return_no_such_bucket() {
        let svc = test_service().await;

        let err = svc
            .get_object_inner(get_req("missing", "k", None))
            .await
            .expect_err("missing bucket get");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .head_object_inner(head_req("missing", "k", Some("v1".into())))
            .await
            .expect_err("missing bucket versioned head");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .get_object_tagging_inner(get_tagging_req("missing", "k", None))
            .await
            .expect_err("missing bucket get tagging");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .put_object_tagging_inner(put_tagging_req("missing", "k", None))
            .await
            .expect_err("missing bucket put tagging");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .delete_object_tagging_inner(delete_tagging_req("missing", "k", None))
            .await
            .expect_err("missing bucket delete tagging");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .get_object_acl_inner(get_acl_req("missing", "k"))
            .await
            .expect_err("missing bucket get acl");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .put_object_acl_inner(put_acl_req("missing", "k"))
            .await
            .expect_err("missing bucket put acl");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);
        let err = svc
            .delete_object_inner(delete_req("missing", "k", Some("v1".into())))
            .await
            .expect_err("missing bucket explicit delete");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);

        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        for err in [
            svc.get_object_inner(get_req("b", "missing", None))
                .await
                .expect_err("missing key get"),
            svc.head_object_inner(head_req("b", "missing", None))
                .await
                .expect_err("missing key head"),
            svc.get_object_tagging_inner(get_tagging_req("b", "missing", None))
                .await
                .expect_err("missing key get tagging"),
            svc.put_object_tagging_inner(put_tagging_req("b", "missing", None))
                .await
                .expect_err("missing key put tagging"),
            svc.delete_object_tagging_inner(delete_tagging_req("b", "missing", None))
                .await
                .expect_err("missing key delete tagging"),
            svc.get_object_acl_inner(get_acl_req("b", "missing"))
                .await
                .expect_err("missing key get acl"),
            svc.put_object_acl_inner(put_acl_req("b", "missing"))
                .await
                .expect_err("missing key put acl"),
        ] {
            assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);
        }
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn delimiter_pages_emit_each_common_prefix_once() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        for key in ["a/1", "a/2", "b", "c/1", "c/2", "d"] {
            svc.repo
                .cas_put_object(
                    "b".into(),
                    key.into(),
                    ObjectWrite {
                        size: 0,
                        content_type: None,
                        etag: Some("e1".into()),
                        content: serde_json::json!({"item": []}),
                        user_metadata: serde_json::json!({}),
                        checksums: serde_json::json!({}),
                        tags: serde_json::json!([]),
                    },
                    super::super::repo::PutCondition::None,
                )
                .await
                .expect("seed object");
        }

        let mut marker: Option<String> = None;
        let mut entries = Vec::new();
        for _ in 0..10 {
            let mut req = list_req("b", Some(1));
            req.input.delimiter = Some("/".into());
            req.input.marker = marker;
            let res = svc
                .list_objects_inner(req)
                .await
                .expect("list objects page");
            for prefix in res.output.common_prefixes.unwrap_or_default() {
                entries.push(format!("prefix:{}", prefix.prefix.expect("prefix")));
            }
            for object in res.output.contents.unwrap_or_default() {
                entries.push(format!("key:{}", object.key.expect("key")));
            }
            if res.output.is_truncated == Some(true) {
                marker = res.output.next_marker;
                assert!(marker.is_some());
            } else {
                assert_eq!(res.output.next_marker, None);
                break;
            }
        }
        assert_eq!(entries, ["prefix:a/", "key:b", "prefix:c/", "key:d"]);

        let mut token: Option<String> = None;
        let mut v2_entries = Vec::new();
        for _ in 0..10 {
            let mut req = list_v2_req("b", Some(1));
            req.input.delimiter = Some("/".into());
            req.input.continuation_token = token;
            let res = svc
                .list_objects_v2_inner(req)
                .await
                .expect("list objects v2 page");
            for prefix in res.output.common_prefixes.unwrap_or_default() {
                v2_entries.push(format!("prefix:{}", prefix.prefix.expect("prefix")));
            }
            for object in res.output.contents.unwrap_or_default() {
                v2_entries.push(format!("key:{}", object.key.expect("key")));
            }
            assert_eq!(res.output.key_count, Some(1));
            if res.output.is_truncated == Some(true) {
                token = res.output.next_continuation_token;
                assert!(token.is_some());
            } else {
                assert_eq!(res.output.next_continuation_token, None);
                break;
            }
        }
        assert_eq!(v2_entries, ["prefix:a/", "key:b", "prefix:c/", "key:d"]);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn list_object_versions_with_max_keys_zero_returns_no_entries() {
        let empty = test_service().await;
        empty
            .repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let res = empty
            .list_object_versions_inner(list_versions_req("b", Some(0)))
            .await
            .expect("empty max-keys=0");
        assert!(res.output.versions.unwrap_or_default().is_empty());
        assert!(res.output.delete_markers.unwrap_or_default().is_empty());
        assert!(res.output.common_prefixes.unwrap_or_default().is_empty());
        assert_eq!(res.output.is_truncated, Some(false));
        assert_eq!(res.output.next_key_marker, None);
        assert_eq!(res.output.next_version_id_marker, None);
        assert_eq!(res.output.max_keys, Some(0));

        let populated = test_service().await;
        seed_versions(&populated, &["a/1", "a/2"]).await;
        let res = populated
            .list_object_versions_inner(list_versions_paged_req("b", 0, Some("/"), None, None))
            .await
            .expect("populated max-keys=0");
        assert!(res.output.versions.unwrap_or_default().is_empty());
        assert!(res.output.delete_markers.unwrap_or_default().is_empty());
        assert!(res.output.common_prefixes.unwrap_or_default().is_empty());
        assert_eq!(res.output.is_truncated, Some(false));
        assert_eq!(res.output.next_key_marker, None);
        assert_eq!(res.output.next_version_id_marker, None);
        assert_eq!(res.output.max_keys, Some(0));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn default_max_keys_is_the_ceiling() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let res = svc
            .list_objects_inner(list_req("b", None))
            .await
            .expect("unset max-keys defaults to the ceiling");
        assert_eq!(res.output.max_keys, Some(1000));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn negative_content_length_is_invalid_argument() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let err = svc
            .put_object_inner(put_req("b", "k", Some(-1)))
            .await
            .expect_err("negative content-length must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let err = svc
            .put_object_inner(put_req("b", "k", None))
            .await
            .expect_err("missing content-length must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::MissingContentLength);
    }

    fn rows<'a>(keys: &'a [&'a str]) -> Vec<ListRow<'a>> {
        let stamp = chrono::Utc::now();
        keys.iter()
            .map(|key| (*key, key.len() as u32, stamp))
            .collect()
    }

    fn listed_keys(objects: &[Object]) -> Vec<&str> {
        objects
            .iter()
            .filter_map(|object| object.key.as_deref())
            .collect()
    }

    fn listed_prefixes(prefixes: &[CommonPrefix]) -> Vec<&str> {
        prefixes
            .iter()
            .filter_map(|common| common.prefix.as_deref())
            .collect()
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn common_prefix_splits_at_the_first_delimiter_after_the_prefix() {
        assert_eq!(
            common_prefix_for("p/a/1", "p/", "/").as_deref(),
            Some("p/a/")
        );
        assert_eq!(common_prefix_for("p/b", "p/", "/"), None);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn common_prefix_splits_the_whole_key_when_the_prefix_does_not_match() {
        // Rows reaching the rollup have already been filtered by the prefix,
        // but the split falls back to the key itself while the listed prefix
        // is still what the common prefix is rebuilt from.
        assert_eq!(common_prefix_for("a/b", "p/", "/").as_deref(), Some("p/a/"));
        assert_eq!(common_prefix_for("abc", "p/", "/"), None);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_without_delimiter_lists_every_row_as_an_object() {
        let (contents, prefixes, next) = rollup_list_page(rows(&["a/1", "b"]), "", None, false);

        assert_eq!(listed_keys(&contents), vec!["a/1", "b"]);
        assert_eq!(contents[0].size, Some(3));
        assert_eq!(prefixes, [] as [s3s::dto::CommonPrefix; 0]);
        assert_eq!(next, None);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_with_delimiter_rolls_shared_prefixes_out_of_the_contents() {
        let (contents, prefixes, _) = rollup_list_page(
            rows(&["photos/1.jpg", "photos/2.jpg", "docs/readme"]),
            "",
            Some("/"),
            false,
        );

        assert_eq!(contents, [] as [s3s::dto::Object; 0]);
        assert_eq!(listed_prefixes(&prefixes), vec!["photos/", "docs/"]);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_treats_a_prefix_that_is_also_a_key_as_a_common_prefix() {
        let (contents, prefixes, _) =
            rollup_list_page(rows(&["a", "a/", "a/b"]), "", Some("/"), false);

        assert_eq!(listed_keys(&contents), vec!["a"]);
        assert_eq!(listed_prefixes(&prefixes), vec!["a/"]);
    }

    fn copy_req(bucket: &str, key: &str, src_key: &str) -> S3Request<CopyObjectInput> {
        // `CopyObjectInput` has no `Default`, so build it through the dto
        // builder rather than spelling out all thirty optional fields.
        let mut builder = CopyObjectInput::builder();
        builder
            .set_bucket(bucket.to_string())
            .set_key(key.to_string())
            .set_copy_source(CopySource::Bucket {
                bucket: bucket.to_string().into(),
                key: src_key.to_string().into(),
                version_id: None,
            });
        let input = builder.build().expect("copy request");

        S3Request {
            input,
            method: http::Method::PUT,
            uri: format!("/{bucket}/{key}").parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// A failed copy releases the references it acquired on the source blobs.
    ///
    /// The copy acquires references before it writes the destination. A later
    /// failure must release those references. Otherwise the source blobs keep
    /// references no object owns.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_failed_copy_releases_the_acquired_blob_references() {
        let svc = test_service().await;
        let blob_id = "copy-blob".to_string();
        svc.repo
            .create_bucket("b".to_string(), None)
            .await
            .expect("create bucket");
        svc.repo
            .register_new_blob(blob_id.clone(), 1)
            .await
            .expect("register the source blob");
        svc.repo
            .cas_put_object(
                "b".to_string(),
                "src".to_string(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("src-etag".into()),
                    content: serde_json::json!({
                        "item": [{"id": blob_id.clone(), "offset": 0, "size": 1}]
                    }),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("seed the source object");

        let before = svc
            .repo
            .blob_ref_count(&blob_id)
            .await
            .expect("read the refcount before the copy");
        assert_eq!(before, 1, "the source object owns one reference");

        let mut req = copy_req("b", "dst", "src");
        req.input.tagging_directive = Some("REPLACE".to_string().into());
        req.input.tagging = Some("no-equals-sign".to_string());

        let err = svc
            .copy_object_inner(req)
            .await
            .expect_err("an invalid tagging header must fail the copy");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let after = svc
            .repo
            .blob_ref_count(&blob_id)
            .await
            .expect("read the refcount after the copy");
        assert_eq!(
            after, before,
            "the failed copy must not keep a new reference"
        );
    }

    /// A cleanup failure keeps the original copy error.
    ///
    /// The copy fails on an invalid tagging header. The cleanup release fails
    /// too. The returned error keeps the tagging error code. The cleanup error
    /// stays in the source chain.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_cleanup_failure_keeps_the_original_copy_error() {
        let svc = test_service().await;
        let blob_id = "copy-cleanup-blob".to_string();
        svc.repo
            .create_bucket("b".to_string(), None)
            .await
            .expect("create bucket");
        svc.repo
            .register_new_blob(blob_id.clone(), 1)
            .await
            .expect("register the source blob");
        svc.repo
            .cas_put_object(
                "b".to_string(),
                "src".to_string(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("src-etag".into()),
                    content: serde_json::json!({
                        "item": [{"id": blob_id, "offset": 0, "size": 1}]
                    }),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("seed the source object");

        let mut req = copy_req("b", "dst", "src");
        req.input.tagging_directive = Some("REPLACE".to_string().into());
        req.input.tagging = Some("no-equals-sign".to_string());

        // This fault fails the release in the compensation path.
        svc.repo.redb_store().set_fault(Fault::BlobRelease, true);

        let err = svc
            .copy_object_inner(req)
            .await
            .expect_err("an invalid tagging header must fail the copy");
        assert_eq!(
            *err.code(),
            S3ErrorCode::InvalidArgument,
            "the cleanup error must not replace the tagging error"
        );

        let context = err.source().expect("the cleanup error is kept as context");
        assert!(
            context.to_string().contains("injected storage failure"),
            "the cleanup error must stay in the source chain: {context}"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_committed_copy_succeeds_when_old_cleanup_fails() {
        let svc = spacious_service().await;
        let source_blob = "copy-source-blob".to_string();
        let old_blob = "copy-old-dest-blob".to_string();
        svc.repo
            .create_bucket("b".to_string(), None)
            .await
            .expect("create bucket");
        svc.repo
            .register_new_blob(source_blob.clone(), 1)
            .await
            .expect("register source blob");
        svc.repo
            .register_new_blob(old_blob.clone(), 1)
            .await
            .expect("register old destination blob");
        svc.repo
            .cas_put_object(
                "b".to_string(),
                "src".to_string(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("src-etag".into()),
                    content: serde_json::json!({
                        "item": [{"id": source_blob.clone(), "offset": 0, "size": 1}]
                    }),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("seed the source object");
        svc.repo
            .cas_put_object(
                "b".to_string(),
                "dst".to_string(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("old-etag".into()),
                    content: serde_json::json!({
                        "item": [{"id": old_blob.clone(), "offset": 0, "size": 1}]
                    }),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                super::super::repo::PutCondition::None,
            )
            .await
            .expect("seed the old destination object");

        svc.repo.redb_store().set_fault(Fault::BlobRelease, true);
        svc.copy_object_inner(copy_req("b", "dst", "src"))
            .await
            .expect("a committed copy must succeed despite old cleanup failure");
        assert!(
            svc.has_pending_blob_cleanup(),
            "the failed cleanup must mark pending cleanup"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&source_blob)
                .await
                .expect("source refs"),
            2,
            "source and destination must keep their source references"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&old_blob)
                .await
                .expect("old destination refs"),
            1,
            "failed old-destination cleanup must keep its reference"
        );
        let destination = svc.repo.get_object("b", "dst").await.expect("destination");
        let metadata: Metadata =
            serde_json::from_value(destination.content).expect("destination metadata");
        assert_eq!(metadata.item[0].id, source_blob);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_committed_put_succeeds_when_old_cleanup_fails() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.put_object_inner(put_body_req("b", "k", Some(3), b"old".to_vec()))
            .await
            .expect("first put");
        let old_blob = object_blob_id(&svc, "k").await;

        svc.repo.redb_store().set_fault(Fault::BlobRelease, true);
        svc.put_object_inner(put_body_req("b", "k", Some(3), b"new".to_vec()))
            .await
            .expect("a committed put must succeed despite old cleanup failure");
        assert!(
            svc.has_pending_blob_cleanup(),
            "the failed cleanup must mark pending cleanup"
        );
        let new_blob = object_blob_id(&svc, "k").await;
        assert_ne!(new_blob, old_blob);
        assert_eq!(
            svc.repo.blob_ref_count(&new_blob).await.expect("new refs"),
            1
        );
        assert_eq!(
            svc.repo.blob_ref_count(&old_blob).await.expect("old refs"),
            1,
            "failed old-object cleanup must keep its reference for retry"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn suspended_put_overwrite_releases_non_latest_null_blob() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        seed_object_blob(&svc, "k", "null", false, "old-null").await;
        seed_object_blob(&svc, "k", "v1", true, "numbered").await;

        svc.put_object_inner(put_body_req("b", "k", Some(4), b"next".to_vec()))
            .await
            .expect("put replacement");
        let new_blob = object_blob_id(&svc, "k").await;

        assert_eq!(
            svc.repo
                .blob_ref_count("numbered")
                .await
                .expect("numbered refs"),
            1,
            "the numbered version must keep its blob"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count("old-null")
                .await
                .expect("old null refs"),
            0,
            "the replaced null row must release its blob"
        );
        assert_eq!(
            svc.repo.blob_ref_count(&new_blob).await.expect("new refs"),
            1
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn suspended_copy_overwrite_releases_non_latest_null_blob() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        svc.put_object_inner(put_body_req("b", "src", Some(3), b"src".to_vec()))
            .await
            .expect("put source");
        let source_blob = object_blob_id(&svc, "src").await;
        seed_object_blob(&svc, "dst", "null", false, "old-dest-null").await;
        seed_object_blob(&svc, "dst", "v1", true, "dest-numbered").await;

        svc.copy_object_inner(copy_req("b", "dst", "src"))
            .await
            .expect("copy over destination");

        assert_eq!(
            svc.repo
                .blob_ref_count("old-dest-null")
                .await
                .expect("old dest null refs"),
            0,
            "the replaced null destination must release its blob"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count("dest-numbered")
                .await
                .expect("dest numbered refs"),
            1,
            "the numbered destination version must keep its blob"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&source_blob)
                .await
                .expect("source refs"),
            2,
            "source and destination share the source blob"
        );
        let dst = svc
            .repo
            .get_object_version("b", "dst", "null")
            .await
            .expect("new null row");
        assert!(dst.is_latest);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn overwrite_release_matches_unversioned_and_enabled_mode() {
        let unversioned = spacious_service().await;
        unversioned
            .repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        unversioned
            .put_object_inner(put_body_req("b", "k", Some(3), b"one".to_vec()))
            .await
            .expect("put first");
        let old_unversioned = object_blob_id(&unversioned, "k").await;
        unversioned
            .put_object_inner(put_body_req("b", "k", Some(3), b"two".to_vec()))
            .await
            .expect("put second");
        let new_unversioned = object_blob_id(&unversioned, "k").await;

        assert_eq!(
            unversioned
                .repo
                .blob_ref_count(&old_unversioned)
                .await
                .expect("old unversioned refs"),
            0
        );
        assert_eq!(
            unversioned
                .repo
                .blob_ref_count(&new_unversioned)
                .await
                .expect("new unversioned refs"),
            1
        );

        let enabled = spacious_service().await;
        enabled
            .repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        enabled
            .repo
            .put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        enabled
            .put_object_inner(put_body_req("b", "k", Some(3), b"one".to_vec()))
            .await
            .expect("put first");
        let old_enabled = object_blob_id(&enabled, "k").await;
        enabled
            .put_object_inner(put_body_req("b", "k", Some(3), b"two".to_vec()))
            .await
            .expect("put second");
        let new_enabled = object_blob_id(&enabled, "k").await;

        assert_eq!(
            enabled
                .repo
                .blob_ref_count(&old_enabled)
                .await
                .expect("old enabled refs"),
            1
        );
        assert_eq!(
            enabled
                .repo
                .blob_ref_count(&new_enabled)
                .await
                .expect("new enabled refs"),
            1
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn copy_rejects_a_delete_marker_source_version() {
        let svc = test_service().await;
        let marker_version = versioned_bucket_with_marker(&svc).await;
        let mut req = copy_req("b", "dst", "k");
        req.input.copy_source = CopySource::Bucket {
            bucket: "b".into(),
            key: "k".into(),
            version_id: Some(marker_version.into()),
        };

        let err = svc
            .copy_object_inner(req)
            .await
            .expect_err("a delete marker has no bytes to copy");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn copy_checks_source_conditions_and_validates_directives() {
        let svc = spacious_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.put_object_inner(put_body_req("b", "src", Some(3), b"abc".to_vec()))
            .await
            .expect("put source");
        let source = svc.repo.get_object("b", "src").await.expect("source row");
        let before = chrono_to_timestamp(source.last_modified - chrono::Duration::seconds(1));
        let after = chrono_to_timestamp(source.last_modified + chrono::Duration::seconds(1));
        let matching =
            s3s::dto::ETagCondition::ETag(ETag::Strong(source.etag.clone().expect("source etag")));
        let other = s3s::dto::ETagCondition::ETag(ETag::Strong("other".into()));

        let mut mismatched = copy_req("b", "dst", "src");
        mismatched.input.copy_source_if_match = Some(other);
        let err = svc
            .copy_object_inner(mismatched)
            .await
            .expect_err("If-Match mismatch must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut none_match = copy_req("b", "dst", "src");
        none_match.input.copy_source_if_none_match = Some(matching.clone());
        let err = svc
            .copy_object_inner(none_match)
            .await
            .expect_err("If-None-Match match must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut unmodified = copy_req("b", "dst", "src");
        unmodified.input.copy_source_if_unmodified_since = Some(before.clone());
        let err = svc
            .copy_object_inner(unmodified)
            .await
            .expect_err("If-Unmodified-Since before source must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut modified = copy_req("b", "dst", "src");
        modified.input.copy_source_if_modified_since = Some(after.clone());
        let err = svc
            .copy_object_inner(modified)
            .await
            .expect_err("If-Modified-Since after source must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);
        assert!(svc.repo.get_object("b", "dst").await.is_err());

        let mut invalid_metadata = copy_req("b", "dst", "src");
        invalid_metadata.input.metadata_directive =
            Some(s3s::dto::MetadataDirective::from("BOGUS".to_string()));
        let err = svc
            .copy_object_inner(invalid_metadata)
            .await
            .expect_err("invalid MetadataDirective must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let mut invalid_tagging = copy_req("b", "dst", "src");
        invalid_tagging.input.tagging_directive =
            Some(s3s::dto::TaggingDirective::from("BOGUS".to_string()));
        let err = svc
            .copy_object_inner(invalid_tagging)
            .await
            .expect_err("invalid TaggingDirective must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let missing_source = CopySource::Bucket {
            bucket: "missing".into(),
            key: "src".into(),
            version_id: None,
        };
        let mut req = copy_req("b", "dst", "src");
        req.input.copy_source = missing_source;
        let err = svc
            .copy_object_inner(req)
            .await
            .expect_err("missing source bucket must fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);

        let mut passing = copy_req("b", "dst", "src");
        passing.input.copy_source_if_match = Some(matching);
        passing.input.copy_source_if_modified_since = Some(before);
        passing.input.copy_source_if_unmodified_since = Some(after);
        svc.copy_object_inner(passing)
            .await
            .expect("matching source conditions must copy");
        assert!(svc.repo.get_object("b", "dst").await.is_ok());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn copy_replace_preserves_checksums_and_reports_destination_time() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let old_time = chrono::Local::now().to_utc() - chrono::Duration::hours(1);
        svc.repo.redb_store().seed_object(&ObjectRow {
            bucket_id: "b".into(),
            id: "src".into(),
            version_id: "null".into(),
            is_latest: true,
            is_delete_marker: false,
            size: 0,
            last_modified: old_time,
            content_type: None,
            etag: Some("etag-src".into()),
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksums: serde_json::json!({"sha256": "keep"}),
            content: serde_json::json!({"item": []}),
        });
        let mut req = copy_req("b", "dst", "src");
        req.input.metadata_directive = Some("REPLACE".to_string().into());

        let res = svc
            .copy_object_inner(req)
            .await
            .expect("copy with replaced metadata");
        let dst = svc.repo.get_object("b", "dst").await.expect("destination");
        assert_eq!(dst.checksums, serde_json::json!({"sha256": "keep"}));

        let last_modified = res
            .output
            .copy_object_result
            .expect("copy result")
            .last_modified
            .expect("last modified");
        assert_ne!(last_modified, chrono_to_timestamp(old_time));
        assert_eq!(last_modified, chrono_to_timestamp(dst.last_modified));
        assert_eq!(res.output.copy_source_version_id, None);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn copy_reports_source_version_id_and_exact_destination_time() {
        let svc = test_service().await;
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        svc.repo
            .put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        svc.put_object_inner(put_body_req("b", "src", Some(1), b"x".to_vec()))
            .await
            .expect("put source");
        let source_version = svc
            .repo
            .latest_version_id("b", "src")
            .await
            .expect("version lookup")
            .expect("source version");
        let res = svc
            .copy_object_inner(copy_req("b", "dst", "src"))
            .await
            .expect("copy versioned source");
        let dst = svc.repo.get_object("b", "dst").await.expect("destination");
        assert_eq!(
            res.output.copy_source_version_id.as_deref(),
            Some(source_version.as_str())
        );
        let last_modified = res
            .output
            .copy_object_result
            .expect("copy result")
            .last_modified
            .expect("last modified");
        assert_eq!(last_modified, chrono_to_timestamp(dst.last_modified));
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_applies_the_listed_prefix_before_the_delimiter() {
        let (contents, prefixes, _) =
            rollup_list_page(rows(&["p/a/1", "p/a/2", "p/b"]), "p/", Some("/"), false);

        assert_eq!(listed_keys(&contents), vec!["p/b"]);
        assert_eq!(listed_prefixes(&prefixes), vec!["p/a/"]);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_of_an_empty_page_is_empty_and_uncursored() {
        let (contents, prefixes, next) = rollup_list_page(Vec::new(), "", Some("/"), false);

        assert_eq!(contents, [] as [s3s::dto::Object; 0]);
        assert_eq!(prefixes, [] as [s3s::dto::CommonPrefix; 0]);
        assert_eq!(next, None);
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn rollup_cursor_is_the_last_row_key_only_when_the_page_was_truncated() {
        let (contents, prefixes, next) = rollup_list_page(rows(&["a", "b"]), "", None, true);

        assert_eq!(listed_keys(&contents), vec!["a", "b"]);
        assert_eq!(prefixes, [] as [s3s::dto::CommonPrefix; 0]);
        assert_eq!(next.as_deref(), Some("b"));

        let (_, _, next) = rollup_list_page(rows(&["a", "b"]), "", None, false);
        assert_eq!(next, None);
    }

    #[test]
    fn oversized_size_clamps_to_max_i64() {
        assert_eq!(response_size(u64::MAX), i64::MAX);
        assert_eq!(response_size(u64::from(u32::MAX)), i64::from(u32::MAX));
    }

    #[test]
    fn oversized_count_clamps_to_max_i32() {
        assert_eq!(response_count(usize::MAX), i32::MAX);
        assert_eq!(response_count(1001), 1001);
    }
}
