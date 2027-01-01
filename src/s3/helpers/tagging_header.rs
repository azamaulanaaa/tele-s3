//! This module parses the `x-amz-tagging` request header into the stored
//! tag-set document. It also does the percent-decoding that parsing needs.
//!
//! It handles the wire format only. The wire format is
//! `Key1=Value1&Key2=Value2`. It arrives on a request. After decoding,
//! the tag set becomes an ordinary [`super::tags`] document. Code outside
//! this file must not parse the query-param form.

use s3s::{S3Error, S3ErrorCode, S3Result};

use super::tags::validate_tags;

/// Percent-decode a form-urlencoded string.
///
/// Decoding works on bytes from start to finish. The code appends escaped
/// octets to a byte buffer. The code assembles the result as UTF-8 once.
/// Multi-byte sequences such as `%C3%A9` remain unchanged. The code does
/// not reinterpret them as Latin-1.
///
/// Never index-slice `input`. A `%` followed by non-ASCII would panic on
/// a non-char boundary. An escape that cannot produce valid UTF-8 gives
/// `InvalidArgument`.
pub(crate) fn percent_decode(input: &str) -> S3Result<String> {
    let invalid = || S3Error::new(S3ErrorCode::InvalidArgument);
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).map_err(|_| invalid())?;
                let byte = u8::from_str_radix(hex, 16).map_err(|_| invalid())?;
                out.push(byte);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| invalid())
}

/// Percent-decode a query string with strict escape validation.
///
/// Every `%` must start two hexadecimal digits. Truncated escapes fail.
pub(crate) fn percent_decode_strict(input: &str) -> S3Result<String> {
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return Err(S3Error::new(S3ErrorCode::InvalidArgument));
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    percent_decode(input)
}

/// Parse the `x-amz-tagging` header (`TaggingHeader`) into the JSON
/// tag-set storage format (`[{"key":..,"value":..}]`). Return `[]` for
/// `None` or an empty header. Enforce the S3 limit of 10 tags.
pub(crate) fn tagging_header_to_json(tagging: Option<&str>) -> S3Result<serde_json::Value> {
    let header = tagging.map_or_default(str::trim);
    if header.is_empty() {
        return Ok(serde_json::json!([]));
    }

    let mut pairs = Vec::new();
    for pair in header.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| S3Error::new(S3ErrorCode::InvalidArgument))?;
        pairs.push((percent_decode(k.trim())?, percent_decode(v.trim())?));
    }
    validate_tags(&pairs)?;

    let list = pairs
        .into_iter()
        .map(|(key, value)| serde_json::json!({"key": key, "value": value}))
        .collect();

    Ok(serde_json::Value::Array(list))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use super::*;

    #[test]
    fn percent_decode_round_trips_utf8() {
        assert_eq!(percent_decode("%C3%A9").unwrap(), "\u{e9}");
        assert_eq!(percent_decode("%E2%82%AC").unwrap(), "\u{20ac}");
        assert_eq!(
            percent_decode("caf%C3%A9=cr%C3%A8me").unwrap(),
            "café=crème"
        );
    }

    #[test]
    fn percent_decode_rejects_non_ascii_after_percent() {
        // Previously this panicked: `input[1..3]` was not a char boundary.
        let err = percent_decode("%\u{20ac}").expect_err("non-ASCII escape must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
        assert_eq!(
            *percent_decode("%\u{20ac}key=v")
                .expect_err("non-ASCII escape must be rejected")
                .code(),
            S3ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn percent_decode_rejects_invalid_utf8_sequences() {
        // A syntactically valid escape pair that is not valid UTF-8 on its own.
        for input in ["%C3", "%FF", "%C3%28"] {
            let err = percent_decode(input).expect_err("invalid UTF-8 must be rejected");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "input {input:?}");
        }
    }

    #[test]
    fn percent_decode_rejects_malformed_hex() {
        for input in ["%ZZ", "%G0", "%0G"] {
            let err = percent_decode(input).expect_err("malformed hex must be rejected");
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "input {input:?}");
        }
    }

    #[test]
    fn percent_decode_handles_plus_and_plain_text() {
        assert_eq!(percent_decode("a+b").unwrap(), "a b");
        assert_eq!(percent_decode("key%20one").unwrap(), "key one");
        assert_eq!(percent_decode("plain-Text_1.0").unwrap(), "plain-Text_1.0");
        assert_eq!(percent_decode("").unwrap(), "");
    }

    #[test]
    fn percent_decode_passes_through_truncated_trailing_escape() {
        // `i + 2 < bytes.len()` is false when fewer than two bytes follow the
        // `%`, so the `%` is copied through literally instead of erroring.
        for (input, expected) in [
            ("abc%", "abc%"),
            ("%41%", "A%"),
            ("ab%4", "ab%4"),
            ("%", "%"),
        ] {
            assert_eq!(percent_decode(input).unwrap(), expected, "input {input:?}");
        }
    }

    #[test]
    fn tagging_header_rejects_duplicate_and_invalid_tags() {
        let err = tagging_header_to_json(Some("k=v&k=other")).expect_err("duplicate key");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let eleven = (0..11)
            .map(|i| format!("k{i}=v"))
            .collect::<Vec<_>>()
            .join("&");
        let err = tagging_header_to_json(Some(&eleven)).expect_err("11 tags");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let err = tagging_header_to_json(Some("=v")).expect_err("empty key");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let long_key = format!("{}=v", "k".repeat(129));
        let err = tagging_header_to_json(Some(&long_key)).expect_err("long key");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let long_value = format!("k={}", "v".repeat(257));
        let err = tagging_header_to_json(Some(&long_value)).expect_err("long value");
        assert_eq!(*err.code(), S3ErrorCode::InvalidTag);
        let boundary = format!("{}={}", "k".repeat(128), "v".repeat(256));
        tagging_header_to_json(Some(&boundary)).expect("boundary tags pass");
    }

    #[test]
    fn tagging_header_parses_utf8_and_rejects_bad_escapes() {
        let parsed = tagging_header_to_json(Some("caf%C3%A9=cr%C3%A8me")).unwrap();
        assert_eq!(parsed[0]["key"], "café");
        assert_eq!(parsed[0]["value"], "crème");

        let err = tagging_header_to_json(Some("key=%\u{20ac}")).expect_err("must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
    }
}
