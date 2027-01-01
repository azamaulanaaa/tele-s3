use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use base64::Engine;
use digest::Digest;
use futures::io::AsyncReadExt;
use s3s::{
    S3Error, S3ErrorCode, S3Request, S3Response, S3Result,
    dto::{
        AbortMultipartUploadInput, AbortMultipartUploadOutput, ChecksumAlgorithm, ChecksumType,
        CompleteMultipartUploadInput, CompleteMultipartUploadOutput, CopyPartResult, CopySource,
        CreateMultipartUploadInput, CreateMultipartUploadOutput, ETag, ListMultipartUploadsInput,
        ListMultipartUploadsOutput, ListPartsInput, ListPartsOutput, MultipartUpload, Part,
        UploadPartCopyInput, UploadPartCopyOutput, UploadPartInput, UploadPartOutput,
    },
};
use tracing::instrument;

use super::TeleS3;
use super::helpers::{
    ExpectedChecksums, StreamingBlobExt, build_put_condition, check_copy_source_conditions,
    chrono_to_timestamp, metadata_to_json, tagging_header_to_json, verify_checksums,
};
use super::objects::{
    checked_content_length, checked_max_uploads, query_i32, read_outcome_to_reader, response_size,
    validate_encoding_type, validated_query,
};
use super::repo::{MultipartCompletion, MultipartUploadStateUpdate, ObjectWrite, Repository};
use super::types::{Metadata, MetadataItem, MultipartUploadPart};
use crate::backend::{
    Backend, ChainReaders, IntegrityDigests, IntegrityReader, ReaderWithHasher, new_publish_id,
};

/// The S3 minimum size for a multipart part.
///
/// S3 rejects every part below 5 MiB except the last part.
const MIN_MULTIPART_PART_SIZE: u64 = 5 * 1024 * 1024;

/// The largest part number S3 accepts.
const MAX_PART_NUMBER: i32 = 10_000;

/// Validate a ListParts marker value.
fn validate_part_marker(marker: i32) -> S3Result<()> {
    if !(0..=MAX_PART_NUMBER).contains(&marker) {
        return Err(S3Error::new(S3ErrorCode::InvalidArgument));
    }
    Ok(())
}

/// Reject an empty upload id from the parsed input or raw query.
fn validate_upload_id(input: &str, query: Option<&String>) -> S3Result<()> {
    if input.is_empty() || query.is_some_and(String::is_empty) {
        return Err(S3Error::new(S3ErrorCode::InvalidArgument));
    }
    Ok(())
}

/// Validate an upload part size before it reaches the backend.
fn validate_part_size(size: u64) -> S3Result<()> {
    if size == 0 {
        return Err(S3Error::new(S3ErrorCode::InvalidArgument));
    }
    Repository::checked_size(size)?;
    Ok(())
}

/// The default and maximum number of parts in one `ListParts` page.
const MAX_PARTS: i32 = 1000;

type PartHashAndChecksums = (String, u32, u32, Vec<u8>, Vec<u8>);

fn checked_max_parts(max_parts: Option<i32>) -> S3Result<usize> {
    let raw = max_parts.unwrap_or(MAX_PARTS);
    if raw < 0 {
        return Err(S3Error::new(S3ErrorCode::InvalidArgument));
    }
    let capped = raw.min(MAX_PARTS);
    usize::try_from(capped).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))
}

/// Reject a part number outside the S3 range.
fn validate_part_number(part_number: i32) -> S3Result<()> {
    if (1..=MAX_PART_NUMBER).contains(&part_number) {
        Ok(())
    } else {
        Err(S3Error::new(S3ErrorCode::InvalidArgument))
    }
}

fn validate_checksum_algorithm(algorithm: Option<&str>) -> S3Result<()> {
    let Some(algorithm) = algorithm else {
        return Ok(());
    };
    if matches!(
        algorithm.to_ascii_uppercase().as_str(),
        "CRC32" | "CRC32C" | "SHA1" | "SHA256"
    ) {
        Ok(())
    } else {
        Err(S3Error::new(S3ErrorCode::InvalidArgument))
    }
}

fn validate_checksum_type(checksum_type: Option<&str>) -> S3Result<()> {
    let Some(checksum_type) = checksum_type else {
        return Ok(());
    };
    if checksum_type.eq_ignore_ascii_case("COMPOSITE") {
        Ok(())
    } else {
        Err(S3Error::new(S3ErrorCode::InvalidArgument))
    }
}

fn checksum_key(algorithm: &str) -> Option<&'static str> {
    match algorithm.to_ascii_uppercase().as_str() {
        "CRC32" => Some("crc32"),
        "CRC32C" => Some("crc32c"),
        "SHA1" => Some("sha1"),
        "SHA256" => Some("sha256"),
        _ => None,
    }
}

fn encode_checksum(bytes: &[u8]) -> String {
    base64::prelude::BASE64_STANDARD.encode(bytes)
}

fn computed_checksum(
    algorithm: &str,
    crc32: u32,
    crc32c: u32,
    sha1: &[u8],
    sha256: &[u8],
) -> Option<String> {
    match algorithm.to_ascii_uppercase().as_str() {
        "CRC32" => Some(encode_checksum(&crc32.to_be_bytes())),
        "CRC32C" => Some(encode_checksum(&crc32c.to_be_bytes())),
        "SHA1" => Some(encode_checksum(sha1)),
        "SHA256" => Some(encode_checksum(sha256)),
        _ => None,
    }
}

fn ensure_computed_checksum(
    checksums: &mut serde_json::Value,
    algorithm: &str,
    crc32: u32,
    crc32c: u32,
    sha1: &[u8],
    sha256: &[u8],
) {
    let Some(key) = checksum_key(algorithm) else {
        return;
    };
    let Some(value) = computed_checksum(algorithm, crc32, crc32c, sha1, sha256) else {
        return;
    };
    let Some(map) = checksums.as_object_mut() else {
        return;
    };
    map.entry(key.to_string())
        .or_insert(serde_json::Value::String(value));
}

fn composite_checksum(algorithm: &str, parts: &[MultipartUploadPart]) -> S3Result<Option<String>> {
    let Some(key) = checksum_key(algorithm) else {
        return Ok(None);
    };
    if parts.is_empty() {
        return Ok(None);
    }
    let mut joined = Vec::new();
    for part in parts {
        let Some(value) = part.checksums.get(key).and_then(serde_json::Value::as_str) else {
            return Ok(None);
        };
        let decoded = base64::prelude::BASE64_STANDARD
            .decode(value.trim())
            .map_err(S3Error::internal_error)?;
        joined.extend_from_slice(&decoded);
    }
    let digest: Vec<u8> = match algorithm.to_ascii_uppercase().as_str() {
        "CRC32" => {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&joined);
            hasher.finalize().to_be_bytes().to_vec()
        }
        "CRC32C" => crc32c::crc32c_append(0, &joined).to_be_bytes().to_vec(),
        "SHA1" => sha1::Sha1::digest(&joined).to_vec(),
        "SHA256" => sha2::Sha256::digest(&joined).to_vec(),
        _ => return Ok(None),
    };
    Ok(Some(format!(
        "{}-{}",
        encode_checksum(&digest),
        parts.len()
    )))
}

fn completed_object_checksums(
    upload_algorithm: Option<&str>,
    parts: &[MultipartUploadPart],
) -> S3Result<serde_json::Value> {
    let mut map = serde_json::Map::new();
    let algorithms: Vec<&str> = match upload_algorithm {
        Some(algorithm) => vec![algorithm],
        None => vec!["CRC32", "CRC32C", "SHA1", "SHA256"],
    };
    for algorithm in algorithms {
        if let Some(value) = composite_checksum(algorithm, parts)?
            && let Some(key) = checksum_key(algorithm)
        {
            map.insert(key.to_string(), serde_json::Value::String(value));
        }
    }
    Ok(serde_json::Value::Object(map))
}

fn validate_requested_part_checksums(
    stored: &serde_json::Value,
    requested: &ExpectedChecksums,
) -> S3Result<()> {
    let requested_json = requested.to_json()?;
    let Some(requested_map) = requested_json.as_object() else {
        return Ok(());
    };
    for (key, value) in requested_map {
        let Some(value) = value.as_str() else {
            continue;
        };
        let stored_value = stored.get(key).and_then(serde_json::Value::as_str);
        if stored_value.map(str::trim) != Some(value.trim()) {
            return Err(S3Error::new(S3ErrorCode::BadDigest));
        }
    }
    Ok(())
}

fn validate_completion_checksums(
    object_checksums: &serde_json::Value,
    requested: &ExpectedChecksums,
) -> S3Result<()> {
    for (key, requested) in [
        ("crc32", requested.crc32.as_deref()),
        ("crc32c", requested.crc32c.as_deref()),
        ("sha1", requested.sha1.as_deref()),
        ("sha256", requested.sha256.as_deref()),
    ] {
        let Some(requested) = requested else {
            continue;
        };
        let actual = object_checksums
            .get(key)
            .and_then(serde_json::Value::as_str);
        if actual.map(str::trim) != Some(requested.trim()) {
            return Err(S3Error::new(S3ErrorCode::BadDigest));
        }
    }
    Ok(())
}

/// Check the S3 minimum part size rule.
///
/// Every part except the part with the highest part number must be at least
/// 5 MiB. A single short part is valid. A short last part is valid.
/// Return true when `etag` matches `hash`.
///
/// The check removes optional quotes and ignores ASCII case.
fn etag_matches_hash(etag: &ETag, hash: &str) -> bool {
    let value = match etag {
        ETag::Strong(value) | ETag::Weak(value) => value.as_str(),
    };

    value.trim().trim_matches('"').eq_ignore_ascii_case(hash)
}

fn validate_multipart_part_sizes(parts: &[(i32, u64)]) -> S3Result<()> {
    let Some(last_part_number) = parts.iter().map(|(part_number, _)| *part_number).max() else {
        return Ok(());
    };

    for (part_number, size) in parts {
        if *part_number != last_part_number && *size < MIN_MULTIPART_PART_SIZE {
            return Err(S3Error::new(S3ErrorCode::EntityTooSmall));
        }
    }

    Ok(())
}

impl<B: Backend> TeleS3<B> {
    /// Clean a rejected UploadPart blob without replacing the request error.
    ///
    /// The intent stays pending until cleanup succeeds. The reconciler can
    /// retry an unconfirmed publish.
    async fn cleanup_rejected_part_blob(&self, id: String, publish_id: &str) {
        let settled = match self.release_blobs_reporting(vec![id]).await {
            Ok(failed) => failed.is_empty(),
            Err(err) => {
                self.mark_blob_cleanup_pending();
                tracing::warn!(
                    operation = "upload_part",
                    error.type = "blob_cleanup",
                    error.message = %err,
                    "part blob cleanup failed. The reconciler will retry it"
                );
                false
            }
        };
        if settled
            && let Err(clear_err) = self
                .repo
                .clear_publish_intents(&[publish_id.to_string()])
                .await
        {
            tracing::warn!(
                operation = "upload_part",
                error.type = "clear_publish_intent",
                error.message = %clear_err,
                "could not clear a settled publish intent"
            );
        }
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn create_multipart_upload_inner(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        validated_query(&req.uri, &["uploads"])?;
        validate_checksum_algorithm(
            req.input
                .checksum_algorithm
                .as_ref()
                .map(|algorithm| algorithm.as_str()),
        )?;
        validate_checksum_type(
            req.input
                .checksum_type
                .as_ref()
                .map(|checksum_type| checksum_type.as_str()),
        )?;
        self.repo.get_bucket(&req.input.bucket).await?;

        let upload_id = uuid::Uuid::new_v4().to_string();

        let content = BTreeMap::<i32, MultipartUploadPart>::new();
        let content_json = serde_json::to_value(&content).map_err(S3Error::internal_error)?;
        let tags = tagging_header_to_json(req.input.tagging.as_deref())?;
        let checksum_algorithm = req
            .input
            .checksum_algorithm
            .as_ref()
            .map(|algorithm| algorithm.as_str().to_string());
        let checksum_type = req
            .input
            .checksum_type
            .as_ref()
            .map(|checksum_type| checksum_type.as_str().to_string());

        self.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: req.input.bucket.clone(),
                key: req.input.key.clone(),
                upload_id: upload_id.clone(),
                content_type: req.input.content_type,
                user_metadata: metadata_to_json(req.input.metadata.clone()),
                tags,
                checksum_algorithm: checksum_algorithm.clone(),
                checksum_type: checksum_type.clone(),
                content: content_json,
            })
            .await?;

        let res = S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(req.input.bucket),
            key: Some(req.input.key),
            upload_id: Some(upload_id),
            checksum_algorithm: checksum_algorithm.map(ChecksumAlgorithm::from),
            checksum_type: checksum_type.map(ChecksumType::from),
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn upload_part_inner(
        &self,
        mut req: S3Request<UploadPartInput>,
    ) -> S3Result<S3Response<UploadPartOutput>> {
        let query = validated_query(&req.uri, &["uploadId", "partNumber"])?;
        validate_upload_id(&req.input.upload_id, query.get("uploadId"))?;
        if let Some(raw_part_number) = query_i32(&query, "partNumber")? {
            validate_part_number(raw_part_number)?;
        }
        validate_part_number(req.input.part_number)?;
        let model = self
            .repo
            .get_multipart_upload_state(&req.input.bucket, &req.input.key, &req.input.upload_id)
            .await?;
        if let (Some(requested), Some(stored)) = (
            req.input.checksum_algorithm.as_ref().map(|a| a.as_str()),
            model.checksum_algorithm.as_deref(),
        ) && !requested.eq_ignore_ascii_case(stored)
        {
            return Err(S3Error::new(S3ErrorCode::BadDigest));
        }

        let size = checked_content_length(req.input.content_length)?;
        validate_part_size(size)?;

        let expected_checksums = ExpectedChecksums::new(
            req.input.checksum_crc32.clone(),
            req.input.checksum_crc32c.clone(),
            req.input.checksum_sha1.clone(),
            req.input.checksum_sha256.clone(),
        );

        let reader = {
            let body_stream = req
                .input
                .body
                .take()
                .ok_or_else(|| S3Error::new(S3ErrorCode::IncompleteBody))?;

            body_stream.into_boxed_reader()
        };

        // Captured outside the block so the failure paths below can clear it
        // and the CAS update can resolve it.
        let publish_id: String;

        let (id, hash_md5, computed_crc32, computed_crc32c, computed_sha1, computed_sha256) = {
            let state = Arc::new(Mutex::new(IntegrityDigests::default()));

            let reader_with_hasher = Box::pin(IntegrityReader::new(reader, state.clone()));

            // As in `put_object_inner`: the intent is durable before the
            // backend is called, and only a confirmed publish clears it.
            let pid = new_publish_id();
            self.repo
                .record_publish_intent(
                    pid.clone(),
                    req.input.bucket.clone(),
                    req.input.key.clone(),
                    size,
                )
                .await?;

            publish_id = pid.clone();

            let id = self
                .backend
                .write(pid.clone(), size, reader_with_hasher)
                .await
                .map_err(S3Error::from)?;

            // Do NOT resolve the intent here: resolution commits with the
            // multipart content update below.

            let mut guard = state
                .lock()
                .map_err(|_| S3Error::new(S3ErrorCode::InternalError))?;
            let hash_md5 = guard.finalize_md5_reset().clone();
            let computed = (
                guard.finalize_crc32(),
                guard.finalize_crc32c(),
                guard.finalize_sha1(),
                guard.finalize_sha256(),
            );
            drop(guard);

            (id, hash_md5, computed.0, computed.1, computed.2, computed.3)
        };

        // The part blob is owned by the multipart upload state until the
        // upload completes (ownership moves to the object) or aborts.
        //
        // Registration stays a separate transaction here (unlike
        // `PutObject`, which publishes blob + object together): the state
        // update that links this blob is a bounded CAS retry loop
        // (`cas_update_multipart_content`). The blob row exists before the
        // state row, so a crash between the two leaves an unreferenced row
        // that the start-up blob reconciler reclaims.
        if let Err(e) = self.repo.register_new_blob(id.clone(), size).await {
            // The backend blob was written but its bookkeeping row never
            // landed; drop the bytes so they do not leak, then propagate
            // the original error.
            if self.discard_backend_blobs(vec![id]).await
                && let Err(clear_err) = self
                    .repo
                    .clear_publish_intents(std::slice::from_ref(&publish_id))
                    .await
            {
                tracing::warn!(
                    operation = "upload_part",
                    error.type = "clear_publish_intent",
                    error.message = %clear_err,
                    "could not clear a settled publish intent"
                );
            }
            return Err(e);
        }

        // `verify_checksums` distinguishes an undecodable client checksum
        // (`InvalidDigest`) from a genuine mismatch (`BadDigest`); both are
        // propagated as-is so the client learns which one happened.
        if let Err(e) = verify_checksums(
            computed_crc32,
            computed_crc32c,
            &computed_sha1,
            &computed_sha256,
            &expected_checksums,
        ) {
            self.cleanup_rejected_part_blob(id.clone(), &publish_id)
                .await;
            return Err(e);
        }

        if let Some(expected) = req.input.content_md5 {
            let Ok(expected_digest) = base64::prelude::BASE64_STANDARD.decode(expected.trim())
            else {
                self.cleanup_rejected_part_blob(id.clone(), &publish_id)
                    .await;
                return Err(S3Error::new(S3ErrorCode::InvalidDigest));
            };

            if expected_digest[..] != hash_md5[..] {
                self.cleanup_rejected_part_blob(id.clone(), &publish_id)
                    .await;
                return Err(S3Error::new(S3ErrorCode::BadDigest));
            }
        }

        let blob_id = id.clone();

        let mut checksums = expected_checksums.to_json()?;
        if let Some(algorithm) = model.checksum_algorithm.as_deref().or(req
            .input
            .checksum_algorithm
            .as_ref()
            .map(|a| a.as_str()))
        {
            ensure_computed_checksum(
                &mut checksums,
                algorithm,
                computed_crc32,
                computed_crc32c,
                &computed_sha1,
                &computed_sha256,
            );
        }
        let response_checksums = ExpectedChecksums::from_json(&checksums);

        let multipart_upload_part = MultipartUploadPart {
            hash: hex::encode(hash_md5),
            metadata_items: vec![MetadataItem {
                id,
                offset: 0,
                size,
            }],
            checksums,
        };

        let replaced = match self
            .repo
            .set_multipart_part(
                &req.input.bucket,
                &req.input.key,
                &req.input.upload_id,
                req.input.part_number,
                multipart_upload_part.clone(),
                Some((&publish_id, &blob_id)),
            )
            .await
        {
            Ok(replaced) => replaced,
            Err(e) => {
                // The blob was registered but never linked into the upload
                // state; release it so it does not leak.
                self.release_blobs(vec![blob_id.clone()]).await?;
                // The release settled this publish, so no intent needs to
                // remain.
                let _ = self
                    .repo
                    .clear_publish_intents(std::slice::from_ref(&publish_id))
                    .await;
                return Err(e);
            }
        };

        // The part row now owns the new blob. Remove any blob the replaced
        // part was the last holder of.
        self.cleanup_committed_blobs(replaced, "upload_part").await;
        let res = S3Response::new(UploadPartOutput {
            e_tag: Some(ETag::Strong(multipart_upload_part.hash)),
            // Echo verified checksums back so SDKs can confirm the part
            // landed intact; unverified (absent) checksums stay absent.
            checksum_crc32: response_checksums.crc32,
            checksum_crc32c: response_checksums.crc32c,
            checksum_sha1: response_checksums.sha1,
            checksum_sha256: response_checksums.sha256,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn complete_multipart_upload_inner(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        let query = validated_query(&req.uri, &["uploadId"])?;
        validate_upload_id(&req.input.upload_id, query.get("uploadId"))?;
        let condition = build_put_condition(
            req.input.if_match.as_ref(),
            req.input.if_none_match.as_ref(),
        )?;

        // Preconditions take precedence over other completion errors, so
        // evaluate them before touching parts; the atomic re-check happens
        // in cas_put_object at commit time.
        self.precondition_gate(&req.input.bucket, &req.input.key, &condition)
            .await?;
        validate_checksum_type(
            req.input
                .checksum_type
                .as_ref()
                .map(|checksum_type| checksum_type.as_str()),
        )?;

        let requested_object_checksums = ExpectedChecksums::new(
            req.input.checksum_crc32.clone(),
            req.input.checksum_crc32c.clone(),
            req.input.checksum_sha1.clone(),
            req.input.checksum_sha256.clone(),
        );
        let requested_checksum_type = req.input.checksum_type.clone();

        let requested_parts = req
            .input
            .multipart_upload
            .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidPart))?
            .parts
            .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidPart))?;
        if requested_parts.is_empty() {
            return Err(S3Error::new(S3ErrorCode::InvalidPart));
        }

        let requested: Vec<(i32, Option<ETag>, ExpectedChecksums)> = requested_parts
            .into_iter()
            .map(|part| {
                let part_number = part
                    .part_number
                    .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidPart))?;
                Ok((
                    part_number,
                    part.e_tag,
                    ExpectedChecksums::new(
                        part.checksum_crc32,
                        part.checksum_crc32c,
                        part.checksum_sha1,
                        part.checksum_sha256,
                    ),
                ))
            })
            .collect::<S3Result<Vec<_>>>()?;
        if requested.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return Err(S3Error::new(S3ErrorCode::InvalidPartOrder));
        }

        let model = self
            .repo
            .get_multipart_upload_state(&req.input.bucket, &req.input.key, &req.input.upload_id)
            .await?;
        validate_checksum_type(model.checksum_type.as_deref())?;
        validate_checksum_algorithm(model.checksum_algorithm.as_deref())?;
        if let (Some(requested), Some(stored)) = (
            requested_checksum_type.as_ref().map(|t| t.as_str()),
            model.checksum_type.as_deref(),
        ) && !requested.eq_ignore_ascii_case(stored)
        {
            return Err(S3Error::new(S3ErrorCode::BadDigest));
        }

        // Keep the raw content so the commit below can prove the state did
        // not change while the object metadata was built.
        let state_content = model.content.clone();
        let mut content =
            serde_json::from_value::<BTreeMap<i32, MultipartUploadPart>>(model.content)
                .map_err(S3Error::internal_error)?;

        let mut filtered_content = Vec::with_capacity(requested.len());
        for (part_number, requested_etag, requested_checksums) in &requested {
            let part = content
                .remove(part_number)
                .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidPart))?;
            let requested_etag = requested_etag
                .as_ref()
                .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidPart))?;
            if !etag_matches_hash(requested_etag, &part.hash) {
                return Err(S3Error::new(S3ErrorCode::InvalidPart));
            }
            validate_requested_part_checksums(&part.checksums, requested_checksums)?;
            filtered_content.push(part);
        }

        // The precondition gate above runs first. A stale If-Match must fail
        // as PreconditionFailed, not as EntityTooSmall.
        let part_sizes: Vec<(i32, u64)> = requested
            .iter()
            .map(|(part_number, _, _)| *part_number)
            .zip(
                filtered_content
                    .iter()
                    .map(|part| part.metadata_items.iter().map(|item| item.size).sum()),
            )
            .collect();
        validate_multipart_part_sizes(&part_sizes)?;

        let metadata_json = {
            let metadata_items = filtered_content
                .iter()
                .flat_map(|v| v.metadata_items.clone())
                .collect::<Vec<_>>();
            let metadata = Metadata {
                item: metadata_items,
            };

            serde_json::to_value(&metadata).map_err(S3Error::internal_error)?
        };

        let size: u64 = filtered_content
            .iter()
            .flat_map(|v| v.metadata_items.iter().map(|i| i.size))
            .sum();
        let etag = {
            let part_count = filtered_content.len();

            // S3's combined ETag: the MD5 of the concatenated per-part
            // digests. Every part carries a real MD5 (including one written by
            // UploadPartCopy, which re-reads the copied bytes to hash them), so
            // all of them contribute. The length/hex test below is defensive
            // only: `MultipartUploadPart::hash` has no serde default, so a part
            // stored without a digest fails deserialization earlier.
            let mut hashes_byte = Vec::new();
            for part in &filtered_content {
                if part.hash.len() == 32
                    && let Ok(bytes) = hex::decode(&part.hash)
                {
                    hashes_byte.extend(bytes);
                }
            }

            let hash_md5 = md5::Md5::digest(&hashes_byte);
            let hash_md5 = hex::encode(hash_md5);

            Some(format!("{hash_md5}-{part_count}"))
        };

        // References this completion retires: the parts left out of the
        // object. The repository adds the replaced row's blob ids inside the
        // completion transaction.
        let mut release_ids: Vec<String> = Vec::new();
        release_ids.extend(content.into_values().flat_map(|multipart_upload_part| {
            multipart_upload_part
                .metadata_items
                .into_iter()
                .map(|i| i.id)
        }));

        let object_checksums =
            completed_object_checksums(model.checksum_algorithm.as_deref(), &filtered_content)?;
        validate_completion_checksums(&object_checksums, &requested_object_checksums)?;

        let data = ObjectWrite {
            size,
            content_type: model.content_type,
            etag: etag.clone(),
            content: metadata_json,
            user_metadata: model.user_metadata,
            checksums: object_checksums.clone(),
            // Pre-tag uploads store NULL; they had no tag support.
            tags: model.tags.clone().unwrap_or(serde_json::json!([])),
        };

        // The object row, the upload-state row and the retired references
        // commit together. A failure at any step rolls all of them back, so
        // a completed object can never share its part references with a
        // state row that still owns them, and no old reference is lost.
        let (version_id, released, versioned) = self
            .repo
            .complete_multipart_upload(MultipartCompletion {
                bucket: req.input.bucket.clone(),
                key: req.input.key.clone(),
                upload_id: req.input.upload_id.clone(),
                expected_content: state_content,
                data,
                condition,
                release_ids,
            })
            .await?;

        // The bookkeeping is final. Remove the backend bytes of blobs whose
        // count reached zero. A cleanup failure leaves their rows for a later
        // retry.
        self.cleanup_committed_blobs(released, "complete_multipart_upload")
            .await;

        let response_version_id = if versioned { Some(version_id) } else { None };
        let response_checksums = ExpectedChecksums::from_json(&object_checksums);

        let res = S3Response::new(CompleteMultipartUploadOutput {
            bucket: Some(req.input.bucket),
            key: Some(req.input.key),
            e_tag: etag.map(ETag::Strong),
            version_id: response_version_id,
            checksum_crc32: response_checksums.crc32,
            checksum_crc32c: response_checksums.crc32c,
            checksum_sha1: response_checksums.sha1,
            checksum_sha256: response_checksums.sha256,
            checksum_type: model.checksum_type.map(ChecksumType::from),
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn abort_multipart_upload_inner(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        let query = validated_query(&req.uri, &["uploadId"])?;
        validate_upload_id(&req.input.upload_id, query.get("uploadId"))?;
        // The state row and its references change together. If the release
        // fails, the state stays, so the upload can be aborted again instead
        // of leaving ownerless references behind.
        let released = self
            .repo
            .delete_multipart_upload_state_releasing_blobs(
                &req.input.bucket,
                &req.input.key,
                &req.input.upload_id,
                |content| {
                    let content = serde_json::from_value::<BTreeMap<i32, MultipartUploadPart>>(
                        content.clone(),
                    )
                    .map_err(S3Error::internal_error)?;

                    Ok(content
                        .into_values()
                        .flat_map(|multipart_upload_part| {
                            multipart_upload_part
                                .metadata_items
                                .into_iter()
                                .map(|i| i.id)
                        })
                        .collect())
                },
            )
            .await?
            .ok_or_else(|| S3Error::new(S3ErrorCode::NoSuchUpload))?;

        // Released parts may be shared with other objects; only
        // unreferenced blobs are removed from the backend.
        self.cleanup_committed_blobs(released, "abort_multipart_upload")
            .await;

        Ok(S3Response::new(AbortMultipartUploadOutput::default()))
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn list_parts_inner(
        &self,
        req: S3Request<ListPartsInput>,
    ) -> S3Result<S3Response<ListPartsOutput>> {
        let query = validated_query(&req.uri, &["uploadId", "max-parts", "part-number-marker"])?;
        validate_upload_id(&req.input.upload_id, query.get("uploadId"))?;
        if let Some(raw_max_parts) = query_i32(&query, "max-parts")? {
            checked_max_parts(Some(raw_max_parts))?;
        }
        if let Some(raw_marker) = query_i32(&query, "part-number-marker")? {
            validate_part_marker(raw_marker)?;
        }
        if let Some(marker) = req.input.part_number_marker {
            validate_part_marker(marker)?;
        }
        let model = self
            .repo
            .get_multipart_upload_state(&req.input.bucket, &req.input.key, &req.input.upload_id)
            .await?;

        let checksum_algorithm = model.checksum_algorithm.clone();
        let checksum_type = model.checksum_type.clone();
        let content = serde_json::from_value::<BTreeMap<i32, MultipartUploadPart>>(model.content)
            .map_err(S3Error::internal_error)?;

        // BTreeMap iteration is ascending by part number already.
        let mut parts: Vec<Part> = content
            .into_iter()
            .filter(|(num, _)| {
                req.input
                    .part_number_marker
                    .is_none_or(|marker| *num > marker)
            })
            .map(|(num, p)| {
                let checksums = ExpectedChecksums::from_json(&p.checksums);
                Part {
                    part_number: Some(num),
                    size: Some(response_size(
                        p.metadata_items.iter().map(|i| i.size).sum::<u64>(),
                    )),
                    e_tag: Some(ETag::Strong(p.hash)),
                    checksum_crc32: checksums.crc32,
                    checksum_crc32c: checksums.crc32c,
                    checksum_sha1: checksums.sha1,
                    checksum_sha256: checksums.sha256,
                    ..Default::default()
                }
            })
            .collect();

        let max_parts = checked_max_parts(req.input.max_parts)?;
        let mut is_truncated = false;
        let mut next_part_number_marker: Option<i32> = None;

        if max_parts == 0 {
            parts.clear();
        } else if parts.len() > max_parts {
            parts.truncate(max_parts);
            next_part_number_marker = parts.last().and_then(|p| p.part_number);
            is_truncated = true;
        }
        let max_parts_value =
            i32::try_from(max_parts).map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;

        let res = S3Response::new(ListPartsOutput {
            bucket: Some(req.input.bucket),
            key: Some(req.input.key),
            upload_id: Some(req.input.upload_id),
            parts: Some(parts),
            is_truncated: Some(is_truncated),
            max_parts: Some(max_parts_value),
            part_number_marker: req.input.part_number_marker,
            next_part_number_marker,
            checksum_algorithm: checksum_algorithm.map(ChecksumAlgorithm::from),
            checksum_type: checksum_type.map(ChecksumType::from),
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn list_multipart_uploads_inner(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        let query = validated_query(
            &req.uri,
            &[
                "uploads",
                "prefix",
                "delimiter",
                "key-marker",
                "upload-id-marker",
                "max-uploads",
                "encoding-type",
            ],
        )?;
        validate_encoding_type(
            req.input.encoding_type.as_ref().map(|value| value.as_str()),
            query.get("encoding-type").map(String::as_str),
        )?;
        if let Some(raw_max_uploads) = query_i32(&query, "max-uploads")? {
            checked_max_uploads(Some(raw_max_uploads))?;
        }
        let max_uploads = checked_max_uploads(req.input.max_uploads)?;
        self.repo.get_bucket(&req.input.bucket).await?;

        let (models, is_truncated) = self
            .repo
            .list_multipart_uploads(
                &req.input.bucket,
                req.input.prefix.as_deref(),
                req.input.key_marker.as_deref(),
                req.input.upload_id_marker.as_deref(),
                Some(max_uploads),
            )
            .await?;

        // Ordered by (key, upload_id) ascending (repo query).
        let uploads: Vec<MultipartUpload> = models
            .iter()
            .map(|model| MultipartUpload {
                key: Some(model.object_id.clone()),
                upload_id: Some(model.upload_id.clone()),
                initiated: model.initiated_at.map(chrono_to_timestamp),
                ..Default::default()
            })
            .collect();

        let (next_key_marker, next_upload_id_marker) = if is_truncated {
            models
                .last()
                .map(|m| (m.object_id.clone(), m.upload_id.clone()))
        } else {
            None
        }
        .map_or((None, None), |(k, u)| (Some(k), Some(u)));

        let res = S3Response::new(ListMultipartUploadsOutput {
            bucket: Some(req.input.bucket),
            uploads: Some(uploads),
            key_marker: req.input.key_marker,
            upload_id_marker: req.input.upload_id_marker,
            next_key_marker,
            next_upload_id_marker,
            max_uploads: Some(max_uploads),
            is_truncated: Some(is_truncated),
            prefix: req.input.prefix,
            ..Default::default()
        });

        Ok(res)
    }

    #[instrument(skip(self), err)]
    pub(crate) async fn upload_part_copy_inner(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        let query = validated_query(&req.uri, &["uploadId", "partNumber"])?;
        validate_upload_id(&req.input.upload_id, query.get("uploadId"))?;
        if let Some(raw_part_number) = query_i32(&query, "partNumber")? {
            validate_part_number(raw_part_number)?;
        }
        validate_part_number(req.input.part_number)?;
        let upload = self
            .repo
            .get_multipart_upload_state(&req.input.bucket, &req.input.key, &req.input.upload_id)
            .await?;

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

        // A source delete marker has no bytes to copy.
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

        let metadata: Metadata =
            serde_json::from_value(model.content).map_err(S3Error::internal_error)?;
        let source_size = u64::from(model.size);

        // Parse "bytes=start-end" (inclusive on both ends per S3 spec).
        let range = match req.input.copy_source_range.as_deref() {
            None => None,
            Some(r) => {
                let body = r
                    .trim()
                    .strip_prefix("bytes=")
                    .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidArgument))?;

                if body.contains(',') {
                    return Err(S3Error::new(S3ErrorCode::InvalidArgument));
                }

                let (start_str, end_str) = body
                    .split_once('-')
                    .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidArgument))?;

                let start = start_str
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;
                let end = end_str
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| S3Error::new(S3ErrorCode::InvalidArgument))?;

                if end < start || end >= source_size {
                    return Err(S3Error::new(S3ErrorCode::InvalidArgument));
                }

                Some((start, end))
            }
        };

        let (read_offset, read_len) = match range {
            Some((start, end)) => (start, end - start + 1),
            None => (0, source_size),
        };

        if read_len == 0 {
            return Err(S3Error::new(S3ErrorCode::InvalidArgument));
        }

        // The requested window [read_offset, read_offset + read_len) is
        // expressed as clipped slices of the source's existing blobs —
        // pure metadata surgery with reference acquisition, no data
        // movement. Every slice holds its own reference, so aborting this
        // upload can never damage the source object.
        let mut part_items: Vec<MetadataItem> = Vec::new();
        {
            let win_start = read_offset;
            let win_end = read_offset + read_len;

            let mut item_start = 0u64;
            for item in &metadata.item {
                if item_start >= win_end {
                    break;
                }

                let item_end = item_start + item.size;
                let overlap_start = item_start.max(win_start);
                let overlap_end = item_end.min(win_end);

                if overlap_start < overlap_end {
                    part_items.push(MetadataItem {
                        id: item.id.clone(),
                        offset: item.offset + (overlap_start - item_start),
                        size: overlap_end - overlap_start,
                    });
                }

                item_start = item_end;
            }

            // The source metadata must fully cover the requested window.
            let covered: u64 = part_items.iter().map(|v| v.size).sum();
            if covered != read_len {
                return Err(S3Error::new(S3ErrorCode::InternalError));
            }
        }

        // Every emitted slice takes its own reference on the shared blobs.
        let acquire_items: Vec<(String, u64)> =
            part_items.iter().map(|v| (v.id.clone(), v.size)).collect();
        self.repo.acquire_blob_refs(&acquire_items).await?;

        // Compute the slice digest by streaming the shared bytes back once.
        // This costs a read pass through the backend per copied part but
        // keeps real ETags on every part and preserves the combined
        // multipart ETag algorithm. Each slice is already a (blob, offset,
        // length) triple, so one ranged backend read per slice suffices.
        let part_hash_result: S3Result<PartHashAndChecksums> = async {
            let reader_futures = part_items.iter().map(|item| {
                self.backend
                    .read(item.id.clone(), item.offset, Some(item.size))
            });

            let readers = futures::future::try_join_all(reader_futures)
                .await
                .map_err(S3Error::from)?
                .into_iter()
                .map(read_outcome_to_reader)
                .collect::<S3Result<Vec<_>>>()?;

            let hasher_md5 = Arc::new(Mutex::new(md5::Md5::new()));
            let state = Arc::new(Mutex::new(IntegrityDigests::default()));
            let computed = {
                // Hashed in fixed-size scratch buffers so the whole part is
                // never held in memory at once.
                let chain_readers = ChainReaders::from_vec(readers);
                let integrity_reader = IntegrityReader::new(chain_readers, state.clone());
                let mut reader_with_hasher =
                    ReaderWithHasher::new(integrity_reader, hasher_md5.clone());

                let mut scratch = vec![0u8; 64 * 1024];
                loop {
                    let n = reader_with_hasher
                        .read(&mut scratch)
                        .await
                        .map_err(S3Error::internal_error)?;
                    if n == 0 {
                        break;
                    }
                }

                let guard = state
                    .lock()
                    .map_err(|_| S3Error::new(S3ErrorCode::InternalError))?;
                (
                    guard.finalize_crc32(),
                    guard.finalize_crc32c(),
                    guard.finalize_sha1(),
                    guard.finalize_sha256(),
                )
            };

            let hash_md5 = hasher_md5
                .lock()
                .map_err(|_| S3Error::new(S3ErrorCode::InternalError))?
                .finalize_reset();

            Ok((
                hex::encode(hash_md5),
                computed.0,
                computed.1,
                computed.2,
                computed.3,
            ))
        }
        .await;

        let (part_hash, computed_crc32, computed_crc32c, computed_sha1, computed_sha256) =
            match part_hash_result {
                Ok(values) => values,
                Err(e) => {
                    let ids: Vec<String> = acquire_items.iter().map(|(id, _)| id.clone()).collect();
                    self.release_blobs(ids).await?;
                    return Err(e);
                }
            };

        let mut checksums = serde_json::json!({});
        if let Some(algorithm) = upload.checksum_algorithm.as_deref() {
            ensure_computed_checksum(
                &mut checksums,
                algorithm,
                computed_crc32,
                computed_crc32c,
                &computed_sha1,
                &computed_sha256,
            );
        }
        let response_checksums = ExpectedChecksums::from_json(&checksums);

        let multipart_upload_part = MultipartUploadPart {
            hash: part_hash.clone(),
            metadata_items: part_items,
            checksums,
        };

        let replaced = match self
            .repo
            .set_multipart_part(
                &req.input.bucket,
                &req.input.key,
                &req.input.upload_id,
                req.input.part_number,
                multipart_upload_part,
                None,
            )
            .await
        {
            Ok(replaced) => replaced,
            Err(e) => {
                let ids: Vec<String> = acquire_items.iter().map(|(id, _)| id.clone()).collect();
                self.release_blobs(ids).await?;
                return Err(e);
            }
        };
        // The part row now owns the new references. Remove any blob the
        // replaced part was the last holder of.
        self.cleanup_committed_blobs(replaced, "upload_part_copy")
            .await;

        let res = S3Response::new(UploadPartCopyOutput {
            copy_part_result: Some(CopyPartResult {
                e_tag: Some(ETag::Strong(part_hash)),
                last_modified: Some(chrono_to_timestamp(chrono::Local::now().to_utc())),
                checksum_crc32: response_checksums.crc32,
                checksum_crc32c: response_checksums.crc32c,
                checksum_sha1: response_checksums.sha1,
                checksum_sha256: response_checksums.sha256,
                ..Default::default()
            }),
            ..Default::default()
        });

        Ok(res)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::backend::{BackendError, BoxedAsyncReader, Memory, ReadOutcome, ReclaimOutcome};
    use crate::s3::TeleS3;
    use crate::storage::{BlobRow, Fault, MetadataStore, PublishIntentRow};

    struct FailingDelete {
        inner: Memory<2, 1>,
        fail_delete: AtomicBool,
    }

    impl FailingDelete {
        fn new() -> Self {
            Self {
                inner: Memory::default(),
                fail_delete: AtomicBool::new(false),
            }
        }

        fn fail_deletes(&self, fail: bool) {
            self.fail_delete.store(fail, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl Backend for FailingDelete {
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

    struct FixedPartId {
        inner: Memory<2, 1>,
        fail_delete: AtomicBool,
        delete_called: AtomicBool,
    }

    impl FixedPartId {
        fn new() -> Self {
            Self {
                inner: Memory::default(),
                fail_delete: AtomicBool::new(false),
                delete_called: AtomicBool::new(false),
            }
        }

        fn fail_deletes(&self, fail: bool) {
            self.fail_delete.store(fail, Ordering::SeqCst);
        }

        fn delete_called(&self) -> bool {
            self.delete_called.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl Backend for FixedPartId {
        async fn write(
            &self,
            publish_id: String,
            size: u64,
            reader: BoxedAsyncReader,
        ) -> Result<String, BackendError> {
            let _ = self.inner.write(publish_id, size, reader).await?;
            Ok("fixed-part".into())
        }

        async fn read(
            &self,
            key: String,
            offset: u64,
            limit: Option<u64>,
        ) -> Result<ReadOutcome, BackendError> {
            self.inner.read(key, offset, limit).await
        }

        async fn delete(&self, _key: String) -> Result<(), BackendError> {
            self.delete_called.store(true, Ordering::SeqCst);
            if self.fail_delete.load(Ordering::SeqCst) {
                return Err(BackendError::Other("delete refused".into()));
            }
            Ok(())
        }

        async fn reclaim_publish(
            &self,
            publish_id: String,
        ) -> Result<ReclaimOutcome, BackendError> {
            self.inner.reclaim_publish(publish_id).await
        }
    }

    async fn failing_service_with_upload() -> (TeleS3<FailingDelete>, String) {
        let store = MetadataStore::in_memory().expect("store");
        let svc = TeleS3::init(FailingDelete::new(), store)
            .await
            .expect("init");
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let upload_id = "u1".to_string();
        svc.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: upload_id.clone(),
                content_type: None,
                user_metadata: serde_json::json!({}),
                tags: serde_json::json!([]),
                checksum_algorithm: None,
                checksum_type: None,
                content: serde_json::json!({}),
            })
            .await
            .expect("create upload state");
        (svc, upload_id)
    }

    async fn test_service_with_upload() -> (TeleS3<Memory<2, 1>>, String) {
        let store = MetadataStore::in_memory().expect("store");
        let svc = TeleS3::init(Memory::default(), store).await.expect("init");
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let upload_id = "u1".to_string();
        svc.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: upload_id.clone(),
                content_type: None,
                user_metadata: serde_json::json!({}),
                tags: serde_json::json!([]),
                checksum_algorithm: None,
                checksum_type: None,
                content: serde_json::json!({}),
            })
            .await
            .expect("create upload state");
        (svc, upload_id)
    }

    async fn intents(svc: &TeleS3<impl Backend>) -> Vec<PublishIntentRow> {
        svc.repo.redb_store().all_publish_intents()
    }

    async fn blob_rows(svc: &TeleS3<impl Backend>) -> Vec<BlobRow> {
        svc.repo.redb_store().all_blobs()
    }

    /// Make every update of a publish intent fail.
    async fn refuse_publish_intent_updates(svc: &TeleS3<impl Backend>) {
        svc.repo
            .redb_store()
            .set_fault(Fault::PublishIntentUpdate, true);
    }

    fn list_parts_req(upload_id: &str, max_parts: Option<i32>) -> S3Request<ListPartsInput> {
        S3Request {
            input: ListPartsInput {
                bucket: "b".to_string(),
                key: "k".to_string(),
                upload_id: upload_id.to_string(),
                max_parts,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: "/b/k".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn upload_part_req(upload_id: &str, content_length: Option<i64>) -> S3Request<UploadPartInput> {
        S3Request {
            input: UploadPartInput {
                bucket: "b".to_string(),
                key: "k".to_string(),
                upload_id: upload_id.to_string(),
                part_number: 1,
                content_length,
                ..Default::default()
            },
            method: http::Method::PUT,
            uri: "/b/k".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// A one-byte `UploadPart` carrying `checksum_crc32` as the client's
    /// `x-amz-checksum-crc32` value.
    fn upload_part_with_crc32_req(
        upload_id: &str,
        checksum_crc32: &str,
    ) -> S3Request<UploadPartInput> {
        let mut req = upload_part_req(upload_id, Some(1));
        req.input.body = Some(s3s::dto::StreamingBlob::from_bytes(
            bytes::Bytes::from_static(b"x"),
        ));
        req.input.checksum_crc32 = Some(checksum_crc32.to_string());
        req
    }

    fn list_uploads_req(
        max_uploads: Option<i32>,
        key_marker: Option<String>,
        upload_id_marker: Option<String>,
    ) -> S3Request<ListMultipartUploadsInput> {
        S3Request {
            input: ListMultipartUploadsInput {
                bucket: "b".to_string(),
                max_uploads,
                key_marker,
                upload_id_marker,
                ..Default::default()
            },
            method: http::Method::GET,
            uri: "/b".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn complete_upload_parts_req(
        upload_id: &str,
        parts: Vec<s3s::dto::CompletedPart>,
    ) -> S3Request<CompleteMultipartUploadInput> {
        S3Request {
            input: CompleteMultipartUploadInput {
                bucket: "b".to_string(),
                key: "k".to_string(),
                upload_id: upload_id.to_string(),
                multipart_upload: Some(s3s::dto::CompletedMultipartUpload { parts: Some(parts) }),
                ..Default::default()
            },
            method: http::Method::POST,
            uri: "/b/k".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn complete_upload_req(upload_id: &str) -> S3Request<CompleteMultipartUploadInput> {
        let etag = hex::encode(md5::Md5::digest(b"x"));
        complete_upload_parts_req(
            upload_id,
            vec![s3s::dto::CompletedPart {
                part_number: Some(1),
                e_tag: Some(ETag::Strong(etag)),
                ..Default::default()
            }],
        )
    }

    fn upload_one_byte_part_req(upload_id: &str) -> S3Request<UploadPartInput> {
        let mut req = upload_part_req(upload_id, Some(1));
        req.input.body = Some(s3s::dto::StreamingBlob::from_bytes(
            bytes::Bytes::from_static(b"x"),
        ));
        req
    }

    fn upload_part_copy_req(
        upload_id: &str,
        part_number: i32,
        copy_source: CopySource,
    ) -> S3Request<UploadPartCopyInput> {
        let mut builder = UploadPartCopyInput::builder();
        builder
            .set_bucket("b".to_string())
            .set_key("k".to_string())
            .set_upload_id(upload_id.to_string())
            .set_part_number(part_number)
            .set_copy_source(copy_source);
        let input = builder.build().expect("upload part copy request");
        S3Request {
            input,
            method: http::Method::PUT,
            uri: format!("/b/k?partNumber={part_number}&uploadId={upload_id}")
                .parse()
                .expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[test]
    fn part_below_the_minimum_size_is_rejected() {
        let parts = [
            (1, MIN_MULTIPART_PART_SIZE - 1),
            (2, MIN_MULTIPART_PART_SIZE),
        ];

        let err =
            validate_multipart_part_sizes(&parts).expect_err("a short non-last part must fail");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooSmall);
    }

    #[test]
    fn part_at_the_minimum_size_is_accepted() {
        let parts = [(1, MIN_MULTIPART_PART_SIZE), (2, MIN_MULTIPART_PART_SIZE)];

        validate_multipart_part_sizes(&parts).expect("a part at the minimum size must pass");
    }

    #[test]
    fn a_short_last_part_is_accepted() {
        let parts = [(1, MIN_MULTIPART_PART_SIZE), (2, 1)];

        validate_multipart_part_sizes(&parts).expect("a short last part must pass");
    }

    #[test]
    fn a_single_short_part_is_accepted() {
        let parts = [(1, 1)];

        validate_multipart_part_sizes(&parts).expect("a single short part must pass");
    }

    fn abort_upload_req(upload_id: &str) -> S3Request<AbortMultipartUploadInput> {
        S3Request {
            input: AbortMultipartUploadInput {
                bucket: "b".to_string(),
                key: "k".to_string(),
                upload_id: upload_id.to_string(),
                ..Default::default()
            },
            method: http::Method::DELETE,
            uri: "/b/k".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    /// Return the blob ids that one stored upload content owns.
    fn upload_blob_ids(content: &serde_json::Value) -> Vec<String> {
        let parts: BTreeMap<i32, MultipartUploadPart> =
            serde_json::from_value(content.clone()).expect("upload content");
        parts
            .into_values()
            .flat_map(|part| part.metadata_items.into_iter().map(|item| item.id))
            .collect()
    }

    /// Make every blob update fail, as a storage fault would.
    async fn fail_blob_updates<B: crate::backend::Backend>(svc: &TeleS3<B>) {
        svc.repo.redb_store().set_fault(Fault::BlobRelease, true);
    }

    async fn allow_blob_updates<B: crate::backend::Backend>(svc: &TeleS3<B>) {
        svc.repo.redb_store().set_fault(Fault::BlobRelease, false);
    }

    /// Make the upload-state row reject deletion, as a storage fault would.
    async fn fail_state_delete<B: crate::backend::Backend>(svc: &TeleS3<B>) {
        svc.repo.redb_store().set_fault(Fault::StateDelete, true);
    }

    async fn allow_state_delete<B: crate::backend::Backend>(svc: &TeleS3<B>) {
        svc.repo.redb_store().set_fault(Fault::StateDelete, false);
    }

    /// A key that holds no object is the normal outcome of a first completion.
    /// It must stay a silent no-op.
    ///
    /// Completion has no pre-read. The repository transaction returns no
    /// replaced-row ids when the null row is absent.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_onto_absent_key_is_not_an_error() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let res = svc
            .complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect("completing onto an absent key is a normal first write");
        assert_eq!(res.output.key.as_deref(), Some("k"));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_rejects_an_empty_parts_list() {
        let (svc, upload_id) = test_service_with_upload().await;

        let err = svc
            .complete_multipart_upload_inner(complete_upload_parts_req(&upload_id, Vec::new()))
            .await
            .expect_err("an empty parts list must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidPart);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive an empty completion");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_rejects_parts_out_of_order() {
        let (svc, upload_id) = test_service_with_upload().await;
        let req = complete_upload_parts_req(
            &upload_id,
            vec![
                s3s::dto::CompletedPart {
                    part_number: Some(2),
                    ..Default::default()
                },
                s3s::dto::CompletedPart {
                    part_number: Some(1),
                    ..Default::default()
                },
            ],
        );

        let err = svc
            .complete_multipart_upload_inner(req)
            .await
            .expect_err("out-of-order parts must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidPartOrder);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive an invalid order");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_rejects_a_stale_or_missing_etag() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let stale = complete_upload_parts_req(
            &upload_id,
            vec![s3s::dto::CompletedPart {
                part_number: Some(1),
                e_tag: Some(ETag::Strong("stale".into())),
                ..Default::default()
            }],
        );
        let err = svc
            .complete_multipart_upload_inner(stale)
            .await
            .expect_err("a stale ETag must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidPart);

        let missing = complete_upload_parts_req(
            &upload_id,
            vec![s3s::dto::CompletedPart {
                part_number: Some(1),
                ..Default::default()
            }],
        );
        let err = svc
            .complete_multipart_upload_inner(missing)
            .await
            .expect_err("a missing ETag must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidPart);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive an invalid ETag");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_accepts_a_quoted_case_insensitive_etag() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let etag = format!("\"{}\"", hex::encode(md5::Md5::digest(b"x")).to_uppercase());
        let req = complete_upload_parts_req(
            &upload_id,
            vec![s3s::dto::CompletedPart {
                part_number: Some(1),
                e_tag: Some(ETag::Strong(etag)),
                ..Default::default()
            }],
        );

        let res = svc
            .complete_multipart_upload_inner(req)
            .await
            .expect("a valid ordered completion must succeed");
        assert_eq!(res.output.key.as_deref(), Some("k"));
    }

    /// A failed state delete must roll the object write back. The upload keeps
    /// its part references. A retry publishes usable bytes.
    ///
    /// Before the fix, the object row was committed first. The state delete ran
    /// in a second transaction. A retry released the previous object's
    /// references after deleting the state. The new object pointed at a blob
    /// that no reference protected.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_keeps_the_upload_when_the_state_delete_fails() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let blob_id = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("part blob id");

        fail_state_delete(&svc).await;
        let err = svc
            .complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect_err("a failed state delete must fail the completion");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
        assert!(
            svc.repo.get_object("b", "k").await.is_err(),
            "a failed completion must not publish the object"
        );
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive for a retry");
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "the surviving upload must still own the part reference"
        );

        allow_state_delete(&svc).await;
        svc.complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect("retry completion");

        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "the completed object must own the part reference"
        );
        assert!(
            matches!(
                svc.backend
                    .read(blob_id, 0, None)
                    .await
                    .expect("read completed blob"),
                ReadOutcome::Present(_)
            ),
            "the completed bytes must survive the retry"
        );
    }

    /// A repeated upload of one part number must release the blob. The replaced
    /// part was the last holder of that blob.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn uploading_a_part_again_releases_the_replaced_blob() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("first upload part");

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let first_blob = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("first blob id");

        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("second upload part");

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let second_blob = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("second blob id");
        assert_ne!(first_blob, second_blob, "the retry must store new bytes");
        assert_eq!(
            svc.repo
                .blob_ref_count(&first_blob)
                .await
                .expect("first ref count"),
            0,
            "the replaced blob must lose its reference"
        );
        assert!(
            matches!(
                svc.backend
                    .read(first_blob, 0, None)
                    .await
                    .expect("read replaced blob"),
                ReadOutcome::Missing
            ),
            "the replaced blob must be removed from the backend"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&second_blob)
                .await
                .expect("second ref count"),
            1,
            "the stored part must own the new blob"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn abort_cleanup_keeps_a_reacquired_blob() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let blob_id = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("part blob id");

        let released = svc
            .repo
            .delete_multipart_upload_state_releasing_blobs("b", "k", &upload_id, |content| {
                Ok(upload_blob_ids(content))
            })
            .await
            .expect("abort state")
            .expect("upload state");
        assert_eq!(released, std::slice::from_ref(&blob_id));
        svc.repo
            .acquire_blob_refs(&[(blob_id.clone(), 1)])
            .await
            .expect("reacquire blob");

        svc.cleanup_released_blobs(released)
            .await
            .expect("cleanup released blobs");
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "cleanup must not decrement a reacquired blob"
        );
        assert!(
            matches!(
                svc.backend
                    .read(blob_id.clone(), 0, None)
                    .await
                    .expect("read blob"),
                ReadOutcome::Present(_)
            ),
            "cleanup must keep the reacquired bytes"
        );

        let released = svc
            .repo
            .release_blob_refs(std::slice::from_ref(&blob_id))
            .await
            .expect("release blob");
        assert_eq!(released, std::slice::from_ref(&blob_id));
        svc.cleanup_released_blobs(vec![blob_id.clone()])
            .await
            .expect("cleanup zero blob");
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            0,
            "zero refs must stay zero"
        );
        assert!(
            matches!(
                svc.backend.read(blob_id, 0, None).await.expect("read blob"),
                ReadOutcome::Missing
            ),
            "zero-ref cleanup must delete the backend bytes"
        );
    }

    /// A failed release of the replaced object's references must roll the
    /// completion back. The old object keeps the bytes it still owns.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_multipart_keeps_the_old_object_when_the_release_fails() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let blob_id = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("part blob id");

        // The old object shares the part blob, so completing it must drop
        // only the old object's reference and keep the bytes.
        svc.repo
            .acquire_blob_refs(&[(blob_id.clone(), 1)])
            .await
            .expect("acquire old object reference");
        svc.repo
            .upsert_object(
                "b".into(),
                "k".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("old-etag".into()),
                    content: serde_json::json!({
                        "item": [{"id": blob_id, "offset": 0, "size": 1}]
                    }),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
            )
            .await
            .expect("seed old object");

        fail_blob_updates(&svc).await;
        svc.complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect_err("a failed release must fail the completion");
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive for a retry");
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            2,
            "the old object and the upload must keep their references"
        );
        assert_eq!(
            svc.repo
                .get_object("b", "k")
                .await
                .expect("old object")
                .etag,
            Some("old-etag".into()),
            "the old object row must stay in place"
        );
        assert!(
            matches!(
                svc.backend
                    .read(blob_id.clone(), 0, None)
                    .await
                    .expect("read shared blob"),
                ReadOutcome::Present(_)
            ),
            "the old object's bytes must stay readable"
        );

        allow_blob_updates(&svc).await;
        svc.complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect("retry completion");

        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "the completed object must own the only remaining reference"
        );
        assert!(
            matches!(
                svc.backend
                    .read(blob_id, 0, None)
                    .await
                    .expect("read shared blob"),
                ReadOutcome::Present(_)
            ),
            "the shared bytes must survive the release of the old object"
        );
    }

    /// A failed blob release must leave the upload in place. It must not delete
    /// the only record of references that are still alive.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn abort_multipart_keeps_the_upload_when_the_blob_release_fails() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("read upload state");
        let blob_id = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("part blob id");

        fail_blob_updates(&svc).await;
        let err = svc
            .abort_multipart_upload_inner(abort_upload_req(&upload_id))
            .await
            .expect_err("a failed release must fail the abort");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("the upload must survive for a retry");
        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            1,
            "a rolled-back abort must not drop the part reference"
        );

        allow_blob_updates(&svc).await;
        svc.abort_multipart_upload_inner(abort_upload_req(&upload_id))
            .await
            .expect("retry abort");

        assert_eq!(
            svc.repo.blob_ref_count(&blob_id).await.expect("ref count"),
            0,
            "a successful abort must release the part reference"
        );
        assert!(
            matches!(
                svc.backend
                    .read(blob_id, 0, None)
                    .await
                    .expect("read aborted blob"),
                ReadOutcome::Missing
            ),
            "a successful abort must remove unreferenced bytes"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn negative_max_uploads_is_invalid_argument() {
        let (svc, _upload_id) = test_service_with_upload().await;

        let err = svc
            .list_multipart_uploads_inner(list_uploads_req(Some(-1), None, None))
            .await
            .expect_err("negative max-uploads must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn list_uploads_paginates_and_reports_next_markers() {
        let (svc, _upload_id) = test_service_with_upload().await;
        svc.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: "u2".into(),
                content_type: None,
                user_metadata: serde_json::json!({}),
                tags: serde_json::json!([]),
                checksum_algorithm: None,
                checksum_type: None,
                content: serde_json::json!({}),
            })
            .await
            .expect("create second upload state");

        let page1 = svc
            .list_multipart_uploads_inner(list_uploads_req(Some(1), None, None))
            .await
            .expect("page 1")
            .output;
        let uploads = page1.uploads.expect("uploads");
        assert_eq!(uploads.len(), 1);
        assert_eq!(uploads[0].key.as_deref(), Some("k"));
        assert_eq!(uploads[0].upload_id.as_deref(), Some("u1"));
        assert_eq!(page1.is_truncated, Some(true));
        assert_eq!(page1.next_key_marker.as_deref(), Some("k"));
        assert_eq!(page1.next_upload_id_marker.as_deref(), Some("u1"));

        let page2 = svc
            .list_multipart_uploads_inner(list_uploads_req(
                Some(1),
                page1.next_key_marker,
                page1.next_upload_id_marker,
            ))
            .await
            .expect("page 2")
            .output;
        let uploads = page2.uploads.expect("uploads");
        assert_eq!(uploads.len(), 1);
        assert_eq!(uploads[0].upload_id.as_deref(), Some("u2"));
        assert_eq!(page2.is_truncated, Some(false));
        assert_eq!(page2.next_key_marker, None);
        assert_eq!(page2.next_upload_id_marker, None);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn list_uploads_reports_stable_initiated_timestamp() {
        let (svc, upload_id) = test_service_with_upload().await;
        let first = svc
            .list_multipart_uploads_inner(list_uploads_req(None, None, None))
            .await
            .expect("list before part")
            .output;
        let initiated = first.uploads.expect("uploads")[0]
            .initiated
            .clone()
            .expect("initiated timestamp");

        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let second = svc
            .list_multipart_uploads_inner(list_uploads_req(None, None, None))
            .await
            .expect("list after part")
            .output;
        assert_eq!(
            second.uploads.expect("uploads")[0].initiated,
            Some(initiated)
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn negative_max_parts_is_invalid_argument() {
        let (svc, upload_id) = test_service_with_upload().await;

        let err = svc
            .list_parts_inner(list_parts_req(&upload_id, Some(-1)))
            .await
            .expect_err("negative max-parts must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn list_parts_defaults_and_caps_max_parts() {
        let (svc, upload_id) = test_service_with_upload().await;
        let mut content = serde_json::Map::new();
        for number in 1..=1001 {
            content.insert(
                number.to_string(),
                serde_json::json!({
                    "hash": format!("{number:032x}"),
                    "metadata_items": [],
                    "checksums": {}
                }),
            );
        }
        svc.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: upload_id.clone(),
                content_type: None,
                user_metadata: serde_json::json!({}),
                tags: serde_json::json!([]),
                checksum_algorithm: None,
                checksum_type: None,
                content: serde_json::Value::Object(content),
            })
            .await
            .expect("overwrite upload content");

        let res = svc
            .list_parts_inner(list_parts_req(&upload_id, None))
            .await
            .expect("default list parts");
        let parts = res.output.parts.expect("parts");
        assert_eq!(parts.len(), 1000);
        assert_eq!(parts[0].part_number, Some(1));
        assert_eq!(parts[999].part_number, Some(1000));
        assert_eq!(res.output.max_parts, Some(1000));
        assert_eq!(res.output.is_truncated, Some(true));
        assert_eq!(res.output.next_part_number_marker, Some(1000));

        let res = svc
            .list_parts_inner(list_parts_req(&upload_id, Some(5000)))
            .await
            .expect("capped list parts");
        assert_eq!(res.output.max_parts, Some(1000));
        assert_eq!(res.output.parts.expect("parts").len(), 1000);

        let res = svc
            .list_parts_inner(list_parts_req(&upload_id, Some(0)))
            .await
            .expect("zero max parts");
        assert_eq!(res.output.parts.expect("parts").len(), 0);
        assert_eq!(res.output.is_truncated, Some(false));
        assert_eq!(res.output.next_part_number_marker, None);
        assert_eq!(res.output.max_parts, Some(0));

        let res = svc
            .list_parts_inner(list_parts_req(&upload_id, Some(1)))
            .await
            .expect("boundary list parts");
        let parts = res.output.parts.expect("parts");
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_number, Some(1));
        assert_eq!(res.output.is_truncated, Some(true));
        assert_eq!(res.output.next_part_number_marker, Some(1));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn negative_content_length_is_invalid_argument() {
        let (svc, upload_id) = test_service_with_upload().await;

        let err = svc
            .upload_part_inner(upload_part_req(&upload_id, Some(-1)))
            .await
            .expect_err("negative content-length must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let err = svc
            .upload_part_inner(upload_part_req(&upload_id, None))
            .await
            .expect_err("missing content-length must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::MissingContentLength);
    }

    #[test]
    fn part_size_validation_accepts_the_repository_maximum() {
        let zero = validate_part_size(0).expect_err("zero size must fail");
        assert_eq!(*zero.code(), S3ErrorCode::InvalidArgument);
        validate_part_size(u64::from(u32::MAX)).expect("maximum stored size must pass");
        let oversized =
            validate_part_size(u64::from(u32::MAX) + 1).expect_err("oversized part must fail");
        assert_eq!(*oversized.code(), S3ErrorCode::EntityTooLarge);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn oversized_upload_part_fails_before_backend_write_and_intent() {
        let (svc, upload_id) = test_service_with_upload().await;
        let mut req = upload_part_req(&upload_id, Some(i64::from(u32::MAX) + 1));
        req.input.body = Some(s3s::dto::StreamingBlob::from_bytes(
            bytes::Bytes::from_static(b"x"),
        ));
        let err = svc
            .upload_part_inner(req)
            .await
            .expect_err("oversized part must fail");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);
        assert!(blob_rows(&svc).await.is_empty());
        assert!(intents(&svc).await.is_empty());
        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("upload state stays");
        assert_eq!(state.content, serde_json::json!({}));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn multipart_query_parameters_are_validated() {
        let (svc, upload_id) = test_service_with_upload().await;

        for uri in [
            "/b/k?uploadId=u1&unknown=1",
            "/b/k?uploadId=u1&uploadId=u2",
            "/b/k?uploadId=u1&max-parts=abc",
            "/b/k?uploadId=u1&part-number-marker=-1",
            "/b/k?uploadId=u1&part-number-marker=10001",
            "/b/k?uploadId=",
            "/b/k?uploadId=%",
            "/b/k?uploadId=u1&uploadId=u%31",
        ] {
            let mut req = list_parts_req(&upload_id, None);
            req.uri = uri.parse().expect("uri");
            let err = svc
                .list_parts_inner(req)
                .await
                .expect_err("invalid ListParts query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{uri}");
        }
        let mut valid_parts = list_parts_req(&upload_id, Some(0));
        valid_parts.uri = "/b/k?uploadId=u%31&part-number-marker=10000&max-parts=0"
            .parse()
            .expect("uri");
        svc.list_parts_inner(valid_parts)
            .await
            .expect("valid ListParts query succeeds");

        for uri in [
            "/b/k?partNumber=1&uploadId=u1&unknown=1",
            "/b/k?partNumber=1&uploadId=u1&partNumber=2",
            "/b/k?partNumber=abc&uploadId=u1",
            "/b/k?partNumber=0&uploadId=u1",
            "/b/k?partNumber=1&uploadId=",
        ] {
            let mut req = upload_part_req(&upload_id, Some(1));
            req.uri = uri.parse().expect("uri");
            let err = svc
                .upload_part_inner(req)
                .await
                .expect_err("invalid UploadPart query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{uri}");
        }

        for uri in ["/b/k?uploadId=u1&unknown=1", "/b/k?uploadId=u1&uploadId=u2"] {
            let mut req = complete_upload_req(&upload_id);
            req.uri = uri.parse().expect("uri");
            let err = svc
                .complete_multipart_upload_inner(req)
                .await
                .expect_err("invalid Complete query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{uri}");
        }
        let mut empty_complete = complete_upload_req(&upload_id);
        empty_complete.input.upload_id.clear();
        let err = svc
            .complete_multipart_upload_inner(empty_complete)
            .await
            .expect_err("empty upload id must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        for uri in [
            "/b?uploads&unknown=1",
            "/b?uploads&max-uploads=abc",
            "/b?uploads&max-uploads=-1",
            "/b?uploads&encoding-type=xml",
        ] {
            let mut req = list_uploads_req(None, None, None);
            req.uri = uri.parse().expect("uri");
            let err = svc
                .list_multipart_uploads_inner(req)
                .await
                .expect_err("invalid ListMultipartUploads query must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{uri}");
        }
        let res = svc
            .list_multipart_uploads_inner(list_uploads_req(None, None, None))
            .await
            .expect("default list uploads");
        assert_eq!(res.output.max_uploads, Some(1000));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_reports_the_specific_checksum_failure() {
        let (svc, upload_id) = test_service_with_upload().await;

        // A decodable but wrong checksum is a digest mismatch.
        let err = svc
            .upload_part_inner(upload_part_with_crc32_req(&upload_id, "AAAAAA=="))
            .await
            .expect_err("a mismatching crc32 must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::BadDigest);

        // An undecodable checksum is a different condition and must not be
        // flattened into the same BadDigest.
        let err = svc
            .upload_part_inner(upload_part_with_crc32_req(&upload_id, "not base64!"))
            .await
            .expect_err("an undecodable crc32 must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidDigest);
        assert!(blob_rows(&svc).await.is_empty());
        assert!(intents(&svc).await.is_empty());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_checksum_failure_keeps_pending_intent_when_delete_fails() {
        let (svc, upload_id) = failing_service_with_upload().await;
        svc.backend.fail_deletes(true);

        let err = svc
            .upload_part_inner(upload_part_with_crc32_req(&upload_id, "AAAAAA=="))
            .await
            .expect_err("a mismatching crc32 must stay BadDigest");
        assert_eq!(*err.code(), S3ErrorCode::BadDigest);
        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].resolved_at.is_none());
        assert!(svc.has_pending_blob_cleanup());
    }

    async fn fixed_part_service_with_upload() -> (TeleS3<FixedPartId>, String) {
        let store = MetadataStore::in_memory().expect("store");
        let svc = TeleS3::init(FixedPartId::new(), store).await.expect("init");
        svc.repo
            .create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let upload_id = "u1".to_string();
        svc.repo
            .upsert_multipart_upload_state(MultipartUploadStateUpdate {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: upload_id.clone(),
                content_type: None,
                user_metadata: serde_json::json!({}),
                tags: serde_json::json!([]),
                checksum_algorithm: None,
                checksum_type: None,
                content: serde_json::json!({}),
            })
            .await
            .expect("create upload state");
        (svc, upload_id)
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_register_failure_cleans_backend_and_intent() {
        let (svc, upload_id) = fixed_part_service_with_upload().await;
        svc.repo
            .register_new_blob("fixed-part".into(), 1)
            .await
            .expect("preexisting blob row makes register fail");
        let err = svc
            .upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect_err("register failure must propagate");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
        assert!(svc.backend.delete_called());
        assert!(intents(&svc).await.is_empty());
        assert_eq!(blob_rows(&svc).await.len(), 1);

        let (svc, upload_id) = fixed_part_service_with_upload().await;
        svc.backend.fail_deletes(true);
        svc.repo
            .register_new_blob("fixed-part".into(), 1)
            .await
            .expect("preexisting blob row makes register fail");
        let err = svc
            .upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect_err("register failure with failed discard must propagate");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);
        assert!(svc.backend.delete_called());
        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1);
        assert!(rows[0].resolved_at.is_none());
        assert_eq!(blob_rows(&svc).await.len(), 1);
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_successful_part_resolves_its_publish_intent() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let rows = intents(&svc).await;
        assert_eq!(rows.len(), 1, "exactly one intent per part: {rows:?}");
        assert!(
            rows[0].resolved_at.is_some(),
            "a confirmed part must resolve its intent: {rows:?}"
        );
        assert!(
            rows[0].blob_id.is_some(),
            "a resolved intent must record the blob id: {rows:?}"
        );
    }

    fn create_upload_req(algorithm: Option<&str>) -> S3Request<CreateMultipartUploadInput> {
        S3Request {
            input: CreateMultipartUploadInput {
                bucket: "b".to_string(),
                key: "k".to_string(),
                checksum_algorithm: algorithm.map(|name| ChecksumAlgorithm::from(name.to_string())),
                ..Default::default()
            },
            method: http::Method::POST,
            uri: "/b/k".parse().expect("uri"),
            headers: http::HeaderMap::new(),
            extensions: http::Extensions::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    fn crc32_checksum(bytes: &[u8]) -> String {
        base64::prelude::BASE64_STANDARD.encode(crc32fast::hash(bytes).to_be_bytes())
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn create_with_checksum_algorithm_stores_it() {
        let (svc, _upload_id) = test_service_with_upload().await;
        let res = svc
            .create_multipart_upload_inner(create_upload_req(Some("SHA256")))
            .await
            .expect("create upload with checksum algorithm");
        assert_eq!(
            res.output.checksum_algorithm.as_ref().map(|a| a.as_str()),
            Some("SHA256")
        );
        let upload_id = res.output.upload_id.expect("upload id");
        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("state");
        assert_eq!(state.checksum_algorithm.as_deref(), Some("SHA256"));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn part_checksum_is_stored_listed_and_completed() {
        let (svc, _upload_id) = test_service_with_upload().await;
        let res = svc
            .create_multipart_upload_inner(create_upload_req(Some("CRC32")))
            .await
            .expect("create upload");
        let upload_id = res.output.upload_id.expect("upload id");
        let part_checksum = crc32_checksum(b"x");

        let res = svc
            .upload_part_inner(upload_part_with_crc32_req(&upload_id, &part_checksum))
            .await
            .expect("upload part");
        assert_eq!(
            res.output.checksum_crc32.as_deref(),
            Some(part_checksum.as_str())
        );

        let parts = svc
            .list_parts_inner(list_parts_req(&upload_id, None))
            .await
            .expect("list parts");
        let listed = parts.output.parts.expect("parts");
        assert_eq!(
            listed[0].checksum_crc32.as_deref(),
            Some(part_checksum.as_str())
        );

        let mut complete = complete_upload_req(&upload_id);
        complete
            .input
            .multipart_upload
            .as_mut()
            .expect("upload")
            .parts
            .as_mut()
            .expect("parts")[0]
            .checksum_crc32 = Some(part_checksum.clone());
        let completed = svc
            .complete_multipart_upload_inner(complete)
            .await
            .expect("complete");
        let composite = completed
            .output
            .checksum_crc32
            .clone()
            .expect("completion checksum");
        let object = svc.repo.get_object("b", "k").await.expect("object");
        assert_eq!(
            object
                .checksums
                .get("crc32")
                .and_then(serde_json::Value::as_str),
            Some(composite.as_str())
        );
        assert!(composite.ends_with("-1"));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn multipart_rejects_full_object_and_unsupported_checksum_settings() {
        let (svc, _upload_id) = test_service_with_upload().await;
        let mut full_object = create_upload_req(Some("SHA256"));
        full_object.input.checksum_type =
            Some(ChecksumType::from_static(ChecksumType::FULL_OBJECT));
        let err = svc
            .create_multipart_upload_inner(full_object)
            .await
            .expect_err("full-object checksum mode is unsupported");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let mut unsupported = create_upload_req(Some("MD5"));
        unsupported.input.checksum_algorithm =
            Some(ChecksumAlgorithm::from_static(ChecksumAlgorithm::MD5));
        let err = svc
            .create_multipart_upload_inner(unsupported)
            .await
            .expect_err("unsupported checksum algorithm must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);

        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let mut complete = complete_upload_req(&upload_id);
        complete.input.checksum_type = Some(ChecksumType::from_static(ChecksumType::FULL_OBJECT));
        let err = svc
            .complete_multipart_upload_inner(complete)
            .await
            .expect_err("full-object completion checksum mode is unsupported");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("upload survives rejected completion");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn complete_rejects_a_mismatching_part_checksum() {
        let (svc, upload_id) = test_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");

        let mut complete = complete_upload_req(&upload_id);
        complete
            .input
            .multipart_upload
            .as_mut()
            .expect("upload")
            .parts
            .as_mut()
            .expect("parts")[0]
            .checksum_crc32 = Some("AAAAAA==".to_string());
        let err = svc
            .complete_multipart_upload_inner(complete)
            .await
            .expect_err("mismatching completion checksum must fail");
        assert_eq!(*err.code(), S3ErrorCode::BadDigest);
        svc.repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("upload stays for retry");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_failed_intent_resolve_keeps_the_part_out_of_the_upload() {
        // The content update and the resolve commit together. Otherwise the
        // upload would link a part whose intent stays pending, and the reclaim
        // pass would later delete the bytes of that live part.
        let (svc, upload_id) = test_service_with_upload().await;
        refuse_publish_intent_updates(&svc).await;

        let err = svc
            .upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect_err("a failed resolve must fail the part upload");
        assert_eq!(*err.code(), S3ErrorCode::InternalError);

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("load upload state");
        assert_eq!(
            state.content,
            serde_json::json!({}),
            "the failed resolve must roll back the part"
        );
        assert!(
            blob_rows(&svc).await.is_empty(),
            "the failed part must not leave a blob row behind"
        );
        assert!(
            intents(&svc).await.is_empty(),
            "the released part settles its publish, so no intent must remain"
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_rejects_invalid_part_numbers_and_accepts_boundaries() {
        let (svc, upload_id) = test_service_with_upload().await;
        for part_number in [0, -1, MAX_PART_NUMBER + 1] {
            let mut req = upload_one_byte_part_req(&upload_id);
            req.input.part_number = part_number;
            let err = svc
                .upload_part_inner(req)
                .await
                .expect_err("invalid part number must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
        }
        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("state");
        assert_eq!(state.content, serde_json::json!({}));

        for part_number in [1, MAX_PART_NUMBER] {
            let mut req = upload_one_byte_part_req(&upload_id);
            req.input.part_number = part_number;
            svc.upload_part_inner(req)
                .await
                .expect("boundary part number must pass");
        }
        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("state");
        let parts: BTreeMap<i32, MultipartUploadPart> =
            serde_json::from_value(state.content).expect("parts");
        assert!(parts.contains_key(&1));
        assert!(parts.contains_key(&MAX_PART_NUMBER));
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_copy_rejects_invalid_part_numbers_and_accepts_boundaries() {
        let (svc, upload_id) = test_service_with_upload().await;
        let missing_source = || CopySource::Bucket {
            bucket: "missing".into(),
            key: "missing".into(),
            version_id: None,
        };
        for part_number in [0, -1, MAX_PART_NUMBER + 1] {
            let err = svc
                .upload_part_copy_inner(upload_part_copy_req(
                    &upload_id,
                    part_number,
                    missing_source(),
                ))
                .await
                .expect_err("invalid part number must fail before the source read");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
        }

        svc.repo
            .create_bucket("src".into(), None)
            .await
            .expect("create source bucket");
        let blob_id = new_publish_id();
        let reader: BoxedAsyncReader = Box::pin(futures::io::Cursor::new(b"x".to_vec()));
        assert_eq!(
            svc.backend
                .write(blob_id.clone(), 1, reader)
                .await
                .expect("write source"),
            blob_id
        );
        svc.repo
            .register_new_blob(blob_id.clone(), 1)
            .await
            .expect("register source blob");
        svc.repo
            .cas_put_object(
                "src".into(),
                "obj".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: None,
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
            .expect("seed source object");
        let source = || CopySource::Bucket {
            bucket: "src".into(),
            key: "obj".into(),
            version_id: None,
        };
        for part_number in [1, MAX_PART_NUMBER] {
            let res = svc
                .upload_part_copy_inner(upload_part_copy_req(&upload_id, part_number, source()))
                .await
                .expect("boundary part number must pass");
            assert!(res.output.copy_part_result.is_some());
        }
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_committed_part_overwrite_succeeds_when_cleanup_fails() {
        let (svc, upload_id) = failing_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("first part");
        let first_blob = upload_blob_ids(
            &svc.repo
                .get_multipart_upload_state("b", "k", &upload_id)
                .await
                .expect("state")
                .content,
        )
        .into_iter()
        .next()
        .expect("first blob");

        svc.backend.fail_deletes(true);
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("a committed part upload must succeed despite cleanup failure");
        assert!(svc.has_pending_blob_cleanup());

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("state");
        let second_blob = upload_blob_ids(&state.content)
            .into_iter()
            .next()
            .expect("second blob");
        assert_ne!(first_blob, second_blob);
        assert_eq!(
            svc.repo
                .blob_ref_count(&first_blob)
                .await
                .expect("first refs"),
            0,
            "the replaced blob row must stay for retry"
        );
        assert_eq!(
            svc.repo
                .blob_ref_count(&second_blob)
                .await
                .expect("second refs"),
            1
        );

        svc.backend.fail_deletes(false);
        assert_eq!(
            svc.reconcile_orphan_blobs().await.expect("retry cleanup"),
            1
        );
        assert_eq!(
            blob_rows(&svc)
                .await
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>(),
            [second_blob]
        );
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_committed_abort_succeeds_when_cleanup_fails() {
        let (svc, upload_id) = failing_service_with_upload().await;
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let blob_id = upload_blob_ids(
            &svc.repo
                .get_multipart_upload_state("b", "k", &upload_id)
                .await
                .expect("state")
                .content,
        )
        .into_iter()
        .next()
        .expect("blob id");

        svc.backend.fail_deletes(true);
        svc.abort_multipart_upload_inner(abort_upload_req(&upload_id))
            .await
            .expect("a committed abort must succeed despite cleanup failure");
        assert!(svc.has_pending_blob_cleanup());
        assert_eq!(svc.repo.blob_ref_count(&blob_id).await.expect("refs"), 0);
        assert_eq!(
            blob_rows(&svc)
                .await
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>(),
            std::slice::from_ref(&blob_id)
        );

        svc.backend.fail_deletes(false);
        assert_eq!(
            svc.reconcile_orphan_blobs().await.expect("retry cleanup"),
            1
        );
        assert!(blob_rows(&svc).await.is_empty());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn a_committed_complete_succeeds_when_cleanup_fails() {
        let (svc, upload_id) = failing_service_with_upload().await;
        let old_blob = "old-object-blob".to_string();
        svc.repo
            .register_new_blob(old_blob.clone(), 1)
            .await
            .expect("register old blob");
        svc.repo
            .cas_put_object(
                "b".into(),
                "k".into(),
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
            .expect("seed old object");
        svc.upload_part_inner(upload_one_byte_part_req(&upload_id))
            .await
            .expect("upload part");
        let new_blob = upload_blob_ids(
            &svc.repo
                .get_multipart_upload_state("b", "k", &upload_id)
                .await
                .expect("state")
                .content,
        )
        .into_iter()
        .next()
        .expect("part blob");

        svc.backend.fail_deletes(true);
        svc.complete_multipart_upload_inner(complete_upload_req(&upload_id))
            .await
            .expect("a committed completion must succeed despite cleanup failure");
        assert!(svc.has_pending_blob_cleanup());
        let object = svc
            .repo
            .get_object("b", "k")
            .await
            .expect("completed object");
        let metadata: Metadata = serde_json::from_value(object.content).expect("object metadata");
        assert_eq!(metadata.item[0].id, new_blob);
        assert_eq!(
            svc.repo.blob_ref_count(&old_blob).await.expect("old refs"),
            0
        );

        svc.backend.fail_deletes(false);
        assert_eq!(
            svc.reconcile_orphan_blobs().await.expect("retry cleanup"),
            1
        );
        assert_eq!(
            blob_rows(&svc)
                .await
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>(),
            [new_blob]
        );
    }

    async fn seed_copy_source(svc: &TeleS3<Memory<2, 1>>) {
        svc.repo
            .create_bucket("src".into(), None)
            .await
            .expect("create source bucket");
        let blob_id = new_publish_id();
        let reader: BoxedAsyncReader = Box::pin(futures::io::Cursor::new(b"x".to_vec()));
        svc.backend
            .write(blob_id.clone(), 1, reader)
            .await
            .expect("write source blob");
        svc.repo
            .register_new_blob(blob_id.clone(), 1)
            .await
            .expect("register source blob");
        svc.repo
            .cas_put_object(
                "src".into(),
                "obj".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("etag-src".into()),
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
            .expect("seed source object");
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_copy_checks_source_conditions() {
        let (svc, upload_id) = test_service_with_upload().await;
        seed_copy_source(&svc).await;
        let source = || CopySource::Bucket {
            bucket: "src".into(),
            key: "obj".into(),
            version_id: None,
        };
        let source_row = svc.repo.get_object("src", "obj").await.expect("source");
        let before = chrono_to_timestamp(source_row.last_modified - chrono::Duration::seconds(1));
        let after = chrono_to_timestamp(source_row.last_modified + chrono::Duration::seconds(1));
        let matching = s3s::dto::ETagCondition::ETag(ETag::Strong("etag-src".into()));
        let other = s3s::dto::ETagCondition::ETag(ETag::Strong("other".into()));

        let mut mismatched = upload_part_copy_req(&upload_id, 1, source());
        mismatched.input.copy_source_if_match = Some(other.clone());
        let err = svc
            .upload_part_copy_inner(mismatched)
            .await
            .expect_err("If-Match mismatch must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut none_match = upload_part_copy_req(&upload_id, 1, source());
        none_match.input.copy_source_if_none_match = Some(matching.clone());
        let err = svc
            .upload_part_copy_inner(none_match)
            .await
            .expect_err("If-None-Match match must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut unmodified = upload_part_copy_req(&upload_id, 1, source());
        unmodified.input.copy_source_if_unmodified_since = Some(before.clone());
        let err = svc
            .upload_part_copy_inner(unmodified)
            .await
            .expect_err("If-Unmodified-Since before source must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let mut modified = upload_part_copy_req(&upload_id, 1, source());
        modified.input.copy_source_if_modified_since = Some(after.clone());
        let err = svc
            .upload_part_copy_inner(modified)
            .await
            .expect_err("If-Modified-Since after source must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        let state = svc
            .repo
            .get_multipart_upload_state("b", "k", &upload_id)
            .await
            .expect("state unchanged");
        assert_eq!(state.content, serde_json::json!({}));

        let mut passing = upload_part_copy_req(&upload_id, 1, source());
        passing.input.copy_source_if_match = Some(matching);
        passing.input.copy_source_if_modified_since = Some(before);
        passing.input.copy_source_if_unmodified_since = Some(after);
        let res = svc
            .upload_part_copy_inner(passing)
            .await
            .expect("matching source conditions must copy");
        assert!(res.output.copy_part_result.is_some());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn upload_part_copy_reports_source_bucket_marker_and_missing_errors() {
        let (svc, upload_id) = test_service_with_upload().await;
        let missing_bucket = CopySource::Bucket {
            bucket: "missing".into(),
            key: "obj".into(),
            version_id: None,
        };
        let err = svc
            .upload_part_copy_inner(upload_part_copy_req(&upload_id, 1, missing_bucket))
            .await
            .expect_err("missing source bucket must fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchBucket);

        svc.repo
            .create_bucket("marked".into(), None)
            .await
            .expect("create marked bucket");
        svc.repo
            .put_bucket_versioning("marked", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        svc.repo
            .cas_put_object(
                "marked".into(),
                "obj".into(),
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
            .expect("put marked object");
        let (marker, is_marker) = svc
            .repo
            .delete_object_versioned("marked", "obj", None)
            .await
            .expect("create marker");
        assert!(is_marker);
        let marker = marker.expect("marker row");
        let marker_source = CopySource::Bucket {
            bucket: "marked".into(),
            key: "obj".into(),
            version_id: Some(marker.version_id.into()),
        };
        let err = svc
            .upload_part_copy_inner(upload_part_copy_req(&upload_id, 1, marker_source))
            .await
            .expect_err("delete marker source must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);

        let missing_key = CopySource::Bucket {
            bucket: "marked".into(),
            key: "missing".into(),
            version_id: None,
        };
        let err = svc
            .upload_part_copy_inner(upload_part_copy_req(&upload_id, 1, missing_key))
            .await
            .expect_err("missing source key must fail");
        assert_eq!(*err.code(), S3ErrorCode::NoSuchKey);
    }
}
