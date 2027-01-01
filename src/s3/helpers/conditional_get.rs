//! This module evaluates conditional GET and HEAD request headers.
//!
//! This module works only on the read side. It works only against an
//! already-loaded object row. It maps `If-Match`, `If-None-Match`,
//! `If-Modified-Since`, and `If-Unmodified-Since` to `412`, `304`, or a
//! pass. The write side uses a different shape. It becomes a
//! compare-and-set inside the publishing transaction.
//! [`super::preconditions`] handles that side.

use std::time::SystemTime;

use chrono::SubsecRound;
use s3s::{
    S3Error, S3ErrorCode, S3Result,
    dto::{ETag, ETagCondition, Timestamp},
};

use crate::storage::ObjectRow;

/// Evaluate copy-source conditions against the source object.
///
/// Any failed condition returns `PreconditionFailed`, as S3 does for copy
/// source headers.
pub(crate) fn check_copy_source_conditions(
    model: &ObjectRow,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
) -> S3Result<()> {
    match check_conditional_get(
        model,
        if_match,
        if_none_match,
        if_modified_since,
        if_unmodified_since,
    ) {
        Ok(()) => Ok(()),
        Err(err)
            if matches!(
                *err.code(),
                S3ErrorCode::PreconditionFailed | S3ErrorCode::NotModified
            ) =>
        {
            Err(S3Error::new(S3ErrorCode::PreconditionFailed))
        }
        Err(err) => Err(err),
    }
}

pub(crate) fn check_conditional_get(
    model: &ObjectRow,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
) -> S3Result<()> {
    fn etag_str(e: &ETag) -> &str {
        match e {
            ETag::Strong(v) | ETag::Weak(v) => v.as_str(),
        }
    }

    let model_etag = model.etag.as_deref().unwrap_or("");
    let model_ts = Timestamp::from(SystemTime::from(model.last_modified.trunc_subsecs(0)));

    if let Some(cond) = if_match {
        match cond {
            ETagCondition::Any => {
                // Existence is guaranteed: the caller only reaches here
                // with `model` already resolved, so `*` passes.
            }
            ETagCondition::ETag(etag) => {
                if etag_str(etag) != model_etag {
                    return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
                }
            }
        }
    } else if let Some(ts) = if_unmodified_since
        && model_ts > *ts
    {
        return Err(S3Error::new(S3ErrorCode::PreconditionFailed));
    }

    if let Some(cond) = if_none_match {
        match cond {
            ETagCondition::Any => {
                return Err(S3Error::new(S3ErrorCode::NotModified));
            }
            ETagCondition::ETag(etag) => {
                if etag_str(etag) == model_etag {
                    return Err(S3Error::new(S3ErrorCode::NotModified));
                }
            }
        }
    } else if let Some(ts) = if_modified_since
        && model_ts <= *ts
    {
        return Err(S3Error::new(S3ErrorCode::NotModified));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

    use chrono::{DateTime, TimeZone, Timelike, Utc};

    use super::*;

    fn row(last_modified: DateTime<Utc>) -> ObjectRow {
        ObjectRow {
            bucket_id: "b".into(),
            id: "k".into(),
            version_id: "null".into(),
            is_latest: true,
            is_delete_marker: false,
            size: 0,
            last_modified,
            content_type: None,
            etag: Some("etag".into()),
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksums: serde_json::json!({}),
            content: serde_json::json!({"item": []}),
        }
    }

    fn timestamp(dt: DateTime<Utc>) -> Timestamp {
        Timestamp::from(SystemTime::from(dt))
    }

    fn etag(value: &str) -> ETagCondition {
        ETagCondition::ETag(ETag::Strong(value.into()))
    }

    #[test]
    fn matching_etag_ignores_failing_dates() {
        let last_modified = Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap();
        let model = row(last_modified);
        let before = timestamp(last_modified - chrono::Duration::seconds(1));
        let after = timestamp(last_modified + chrono::Duration::seconds(1));

        let matching = etag("etag");
        let other = etag("other");
        check_conditional_get(&model, Some(&matching), None, None, Some(&before))
            .expect("If-Match true ignores a failing If-Unmodified-Since");
        check_copy_source_conditions(&model, Some(&matching), None, None, Some(&before))
            .expect("copy with matching ETag ignores failing date");

        check_conditional_get(&model, None, Some(&other), Some(&after), None)
            .expect("If-None-Match false ignores a failing If-Modified-Since");
        check_copy_source_conditions(&model, None, Some(&other), Some(&after), None)
            .expect("copy with non-matching ETag ignores failing date");
    }

    #[test]
    fn same_second_dates_compare_at_whole_seconds() {
        let last_modified = Utc
            .with_ymd_and_hms(2025, 1, 1, 0, 0, 0)
            .unwrap()
            .with_nanosecond(900_000_000)
            .unwrap();
        let model = row(last_modified);
        let same_second = timestamp(Utc.with_ymd_and_hms(2025, 1, 1, 0, 0, 0).unwrap());

        let err = check_conditional_get(&model, None, None, Some(&same_second), None)
            .expect_err("same-second If-Modified-Since must fail");
        assert_eq!(*err.code(), S3ErrorCode::NotModified);
        let err = check_copy_source_conditions(&model, None, None, Some(&same_second), None)
            .expect_err("same-second copy If-Modified-Since must fail");
        assert_eq!(*err.code(), S3ErrorCode::PreconditionFailed);

        check_conditional_get(&model, None, None, None, Some(&same_second))
            .expect("same-second If-Unmodified-Since must pass after whole-second truncation");
        check_copy_source_conditions(&model, None, None, None, Some(&same_second))
            .expect("same-second copy If-Unmodified-Since must pass");
    }
}
