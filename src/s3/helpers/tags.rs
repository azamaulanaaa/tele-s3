//! This module converts between the S3 tag set and its stored JSON
//! document.
//!
//! This module handles the in-memory tag set and its persisted form. It
//! handles nothing about the wire format. [`super::tagging_header`]
//! converts a `x-amz-tagging` header into a tag set.

use std::collections::HashSet;

use s3s::{S3Error, S3ErrorCode, S3Result};

pub(crate) const MAX_TAG_COUNT: usize = 10;
pub(crate) const MAX_TAG_KEY_LENGTH: usize = 128;
pub(crate) const MAX_TAG_VALUE_LENGTH: usize = 256;

/// Validate tag count, keys, values, and duplicate keys.
pub(crate) fn validate_tags(tags: &[(String, String)]) -> S3Result<()> {
    if tags.len() > MAX_TAG_COUNT {
        return Err(S3Error::new(S3ErrorCode::InvalidTag));
    }

    let mut seen = HashSet::with_capacity(tags.len());
    for (key, value) in tags {
        if key.is_empty()
            || key.len() > MAX_TAG_KEY_LENGTH
            || value.len() > MAX_TAG_VALUE_LENGTH
            || !seen.insert(key.as_str())
        {
            return Err(S3Error::new(S3ErrorCode::InvalidTag));
        }
    }

    Ok(())
}

pub(crate) fn tags_to_json(tagging: s3s::dto::Tagging) -> S3Result<serde_json::Value> {
    let mut pairs = Vec::with_capacity(tagging.tag_set.len());
    for tag in tagging.tag_set {
        pairs.push((tag.key.unwrap_or_default(), tag.value.unwrap_or_default()));
    }
    validate_tags(&pairs)?;

    let list: Vec<serde_json::Value> = pairs
        .into_iter()
        .map(|(key, value)| serde_json::json!({"key": key, "value": value}))
        .collect();

    Ok(serde_json::Value::Array(list))
}

pub(crate) fn json_to_tag_set(value: &serde_json::Value) -> Vec<s3s::dto::Tag> {
    value.as_array().map_or_default(|entries| {
        entries
            .iter()
            .filter_map(|entry| {
                let key = entry.get("key")?.as_str()?.to_string();
                let tag_value = entry.get("value")?.as_str()?.to_string();

                Some(s3s::dto::Tag {
                    key: Some(key),
                    value: Some(tag_value),
                })
            })
            .collect()
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use super::*;
    use s3s::dto::{Tag, Tagging};

    fn tagging(pairs: &[(&str, &str)]) -> Tagging {
        Tagging {
            tag_set: pairs
                .iter()
                .map(|(key, value)| Tag {
                    key: Some((*key).to_string()),
                    value: Some((*value).to_string()),
                })
                .collect(),
        }
    }

    #[test]
    fn tag_request_validation_enforces_s3_limits() {
        let eleven: Vec<(String, String)> =
            (0..11).map(|i| (format!("k{i}"), "v".into())).collect();
        let eleven_ref: Vec<(&str, &str)> = eleven
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let err = tags_to_json(tagging(&eleven_ref)).expect_err("11 tags must fail");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);

        let long_key = "k".repeat(129);
        let long_value = "v".repeat(257);
        for invalid in [
            vec![(String::new(), "v".to_string())],
            vec![
                ("k".to_string(), "v".to_string()),
                ("k".to_string(), "other".to_string()),
            ],
            vec![(long_key, "v".to_string())],
            vec![("k".to_string(), long_value)],
        ] {
            let err = validate_tags(&invalid).expect_err("invalid tags must fail");
            assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        }

        let key = "k".repeat(128);
        let value = "v".repeat(256);
        validate_tags(&[(key.clone(), value.clone())]).expect("boundary tags must pass");
        tags_to_json(tagging(&[(key.as_str(), value.as_str())]))
            .expect("boundary tags must convert");
    }
}
