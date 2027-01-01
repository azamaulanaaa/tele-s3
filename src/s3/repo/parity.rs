//! Cross-backend parity tests.
//!
//! Every scenario runs against an in-memory redb store and an in-memory SQLite
//! store. Both must return the same result for the same public calls.

#![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

use chrono::{Duration, Utc};
use s3s::{S3ErrorCode, S3Result};

use super::{
    MultipartCompletion, MultipartUploadStateUpdate, ObjectWrite, PutCondition, Repository,
};
use crate::storage::MetadataStore;

/// The two repositories under test.
async fn backends() -> [(&'static str, Repository); 2] {
    let redb = Repository::init(MetadataStore::in_memory().expect("redb store"))
        .await
        .expect("redb repository");
    let sqlite = Repository::init(
        MetadataStore::in_memory_sqlite()
            .await
            .expect("SQLite store"),
    )
    .await
    .expect("SQLite repository");

    [("redb", redb), ("sqlite", sqlite)]
}

fn write(etag: &str) -> ObjectWrite {
    ObjectWrite {
        size: 1,
        content_type: Some("text/plain".into()),
        etag: Some(etag.into()),
        content: serde_json::json!({"item": []}),
        user_metadata: serde_json::json!({"a": "1"}),
        checksums: serde_json::json!({}),
        tags: serde_json::json!([]),
    }
}

fn content_for(blob_id: &str) -> serde_json::Value {
    serde_json::json!({"item": [{"id": blob_id, "offset": 0, "size": 1}]})
}

/// Assert that a result failed with `code`.
fn assert_code<T: std::fmt::Debug>(result: S3Result<T>, code: S3ErrorCode, backend: &str) {
    match result {
        Ok(value) => panic!("{backend}: expected {code:?}, got {value:?}"),
        Err(err) => assert_eq!(*err.code(), code, "{backend}: {err:?}"),
    }
}

#[tokio::test]
async fn buckets_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), Some("us-east-1".into()))
            .await
            .unwrap_or_else(|e| panic!("{name}: create bucket: {e:?}"));

        assert!(repo.bucket_exists("b").await.expect("exists"));
        assert!(!repo.bucket_exists("missing").await.expect("missing"));

        let buckets = repo.list_buckets().await.expect("list buckets");
        assert_eq!(buckets.len(), 1, "{name}");
        assert_eq!(buckets[0].id, "b", "{name}");
        assert_eq!(buckets[0].region.as_deref(), Some("us-east-1"), "{name}");

        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        assert_eq!(
            repo.get_bucket_versioning("b")
                .await
                .expect("versioning")
                .as_deref(),
            Some("Enabled"),
            "{name}"
        );

        assert_code(
            repo.create_bucket("b".into(), None).await,
            S3ErrorCode::BucketAlreadyExists,
            name,
        );

        repo.cas_put_object("b".into(), "k".into(), write("e1"), PutCondition::None)
            .await
            .expect("put object");
        assert_eq!(
            repo.get_bucket_object_count("b").await.expect("count"),
            1,
            "{name}"
        );

        assert_code(
            repo.delete_bucket("b").await,
            S3ErrorCode::BucketNotEmpty,
            name,
        );
        assert!(repo.bucket_exists("b").await.expect("still exists"));

        let version_id = repo
            .get_object("b", "k")
            .await
            .expect("read object")
            .version_id;
        repo.delete_object_versioned("b", "k", Some(&version_id))
            .await
            .expect("delete object");
        repo.delete_bucket("b").await.expect("delete bucket");
        assert!(!repo.bucket_exists("b").await.expect("deleted"));
    }
}

#[tokio::test]
async fn delete_bucket_is_atomic_and_reports_missing_or_nonempty() {
    for (name, repo) in backends().await {
        assert_code(
            repo.delete_bucket("missing").await,
            S3ErrorCode::NoSuchBucket,
            name,
        );

        repo.create_bucket("objs".into(), None)
            .await
            .expect("create bucket");
        repo.cas_put_object("objs".into(), "k".into(), write("e1"), PutCondition::None)
            .await
            .expect("put object");
        assert_code(
            repo.delete_bucket("objs").await,
            S3ErrorCode::BucketNotEmpty,
            name,
        );
        assert!(repo.bucket_exists("objs").await.expect("object bucket"));
        repo.delete_object_versioned("objs", "k", None)
            .await
            .expect("delete object");
        repo.delete_bucket("objs")
            .await
            .expect("empty bucket delete");
        assert!(!repo.bucket_exists("objs").await.expect("deleted bucket"));

        repo.create_bucket("uploads".into(), None)
            .await
            .expect("create bucket");
        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "uploads".into(),
            key: "k".into(),
            upload_id: "u".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: None,
            checksum_type: None,
            content: serde_json::json!({}),
        })
        .await
        .expect("create upload");
        assert_code(
            repo.delete_bucket("uploads").await,
            S3ErrorCode::BucketNotEmpty,
            name,
        );
        assert!(repo.bucket_exists("uploads").await.expect("upload bucket"));
        repo.delete_multipart_upload_state("uploads", "k", "u")
            .await
            .expect("delete upload");
        repo.delete_bucket("uploads")
            .await
            .expect("empty bucket delete");
        assert!(!repo.bucket_exists("uploads").await.expect("deleted bucket"));
    }
}

#[tokio::test]
async fn objects_and_listings_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        for key in ["a", "a/x", "a/y", "b"] {
            repo.cas_put_object(
                "b".into(),
                key.into(),
                ObjectWrite {
                    size: 7,
                    content_type: None,
                    etag: Some(format!("etag-{key}")),
                    content: serde_json::json!({"item": []}),
                    user_metadata: serde_json::json!({"a": "1"}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                PutCondition::None,
            )
            .await
            .unwrap_or_else(|e| panic!("{name}: put {key}: {e:?}"));
        }

        let rows = repo
            .list_objects("b", None, None, None, 1000)
            .await
            .expect("list");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a", "a/x", "a/y", "b"],
            "{name}"
        );
        assert!(rows.iter().all(|r| r.size == 7), "{name}");

        let rows = repo
            .list_objects("b", Some("a/".into()), None, None, 1000)
            .await
            .expect("list prefix");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a/x", "a/y"],
            "{name}"
        );

        let rows = repo
            .list_objects("b", Some("a/".into()), Some("/".into()), None, 1000)
            .await
            .expect("list delimiter under a prefix");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a/x", "a/y"],
            "{name}: no further delimiter under the prefix"
        );

        let rows = repo
            .list_objects("b", None, Some("/".into()), None, 1000)
            .await
            .expect("list delimiter");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a", "a/x", "b"],
            "{name}: one row per common prefix"
        );

        let rows = repo
            .list_objects("b", None, Some("/".into()), Some("a/x".into()), 1000)
            .await
            .expect("list delimiter after group marker");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["b"],
            "{name}: a marker inside a prefix group skips the rest of that group"
        );

        let rows = repo
            .list_objects("b", None, None, Some("a".into()), 1000)
            .await
            .expect("list marker");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a/x", "a/y", "b"],
            "{name}"
        );

        let rows = repo
            .list_objects("b", None, None, None, 2)
            .await
            .expect("bounded page");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a", "a/x"],
            "{name}"
        );

        let object = repo.get_object("b", "a/x").await.expect("get object");
        assert_eq!(object.id, "a/x", "{name}");
        assert_eq!(object.etag.as_deref(), Some("etag-a/x"), "{name}");
        assert_eq!(object.user_metadata["a"], "1", "{name}");
        assert!(repo.object_exists("b", "a/x").await.expect("exists"));
        assert!(!repo.object_exists("b", "nope").await.expect("missing"));

        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list versions");
        assert!(markers.is_empty(), "{name}");
        assert_eq!(
            versions.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a", "a/x", "a/y", "b"],
            "{name}"
        );
        assert_eq!(versions.iter().filter(|r| r.is_latest).count(), 4, "{name}");

        assert_code(
            repo.get_object("b", "nope").await,
            S3ErrorCode::NoSuchKey,
            name,
        );
    }
}

#[tokio::test]
async fn version_marker_same_timestamp_tiebreak_matches_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        for etag in ["e1", "e2", "e3"] {
            repo.cas_put_object("b".into(), "k".into(), write(etag), PutCondition::None)
                .await
                .expect("put version");
        }
        let (versions, _) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list versions");
        assert_eq!(versions.len(), 3, "{name}");
        let shared_time = Utc::now();
        for row in &versions {
            repo.set_version_last_modified_for_test("b", "k", &row.version_id, shared_time)
                .await
                .expect("set shared timestamp");
        }
        let mut ids: Vec<String> = versions.iter().map(|row| row.version_id.clone()).collect();
        ids.sort();

        let (ordered, _) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list equal-timestamp versions");
        assert_eq!(
            ordered
                .iter()
                .map(|row| row.version_id.clone())
                .collect::<Vec<_>>(),
            ids,
            "{name}: equal timestamps order by version id"
        );

        let mut marker = None;
        let mut walk = Vec::new();
        while walk.len() < 4 {
            let (page, _) = repo
                .list_object_versions(
                    "b",
                    None,
                    None,
                    marker.as_ref().map(|_| "k".to_string()),
                    marker.clone(),
                    Some(1),
                )
                .await
                .expect("version page");
            let Some(row) = page.first() else {
                break;
            };
            walk.push(row.version_id.clone());
            marker = Some(row.version_id.clone());
        }
        assert_eq!(
            walk, ids,
            "{name}: pagination must yield every version once"
        );

        let latest = ordered
            .iter()
            .find(|row| row.is_latest)
            .expect("one latest version")
            .version_id
            .clone();
        let expected_next = ids
            .iter()
            .find(|id| **id != latest)
            .expect("a remaining version")
            .clone();
        repo.delete_object_versioned("b", "k", Some(latest.as_str()))
            .await
            .expect("delete latest version");
        assert_eq!(
            repo.get_object("b", "k")
                .await
                .expect("promoted object")
                .version_id,
            expected_next,
            "{name}: deletion must promote the next version in list order"
        );
    }
}

#[tokio::test]
async fn version_delimiter_paging_matches_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        for (key, etag) in [("a/1", "e1"), ("a/1", "e2"), ("a/2", "e3"), ("b", "e4")] {
            repo.cas_put_object("b".into(), key.into(), write(etag), PutCondition::None)
                .await
                .expect("put version");
        }

        let (versions, markers) = repo
            .list_object_versions("b", None, Some("/".into()), None, None, Some(2))
            .await
            .expect("logical page");
        assert!(
            markers.is_empty(),
            "{name}: no delete markers in this fixture"
        );
        assert_eq!(
            versions
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["a/1", "b"],
            "{name}: max-keys counts logical entries"
        );

        let (page1, _) = repo
            .list_object_versions("b", None, Some("/".into()), None, None, Some(1))
            .await
            .expect("page 1");
        assert_eq!(page1.len(), 1, "{name}");
        assert_eq!(page1[0].id, "a/1", "{name}");
        let (page2, _) = repo
            .list_object_versions(
                "b",
                None,
                Some("/".into()),
                Some(page1[0].id.clone()),
                Some(page1[0].version_id.clone()),
                Some(1),
            )
            .await
            .expect("page 2");
        assert_eq!(
            page2.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            ["b"],
            "{name}: a marker inside a prefix group skips the rest of the group"
        );
    }
}

#[tokio::test]
async fn prefix_unicode_keys_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        let tricky = "a/\u{10FFFF}x";

        for key in [tricky, "a/z", "A/upper"] {
            repo.cas_put_object(
                "b".into(),
                key.into(),
                write(&format!("etag-{key}")),
                PutCondition::None,
            )
            .await
            .expect("put");
        }

        let rows = repo
            .list_objects("b", Some("a/".into()), None, None, 100)
            .await
            .expect("list prefix");
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a/z", tricky],
            "{name}: prefix match is case-sensitive and has no upper bound"
        );

        let rows = repo
            .list_objects("b", Some("a/".into()), None, Some("z".into()), 100)
            .await
            .expect("marker past prefix");
        assert!(rows.is_empty(), "{name}");

        let (versions, markers) = repo
            .list_object_versions("b", Some("a/".into()), None, None, None, Some(100))
            .await
            .expect("versions");
        assert!(markers.is_empty(), "{name}");
        assert_eq!(
            versions.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["a/z", tricky],
            "{name}"
        );
    }
}

#[tokio::test]
async fn versioning_and_delete_markers_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");

        let (first, _, _) = repo
            .cas_put_object("b".into(), "k".into(), write("e1"), PutCondition::None)
            .await
            .expect("put 1");
        let (second, _, _) = repo
            .cas_put_object("b".into(), "k".into(), write("e2"), PutCondition::None)
            .await
            .expect("put 2");
        assert_ne!(first, second, "{name}");
        assert_eq!(
            repo.get_object("b", "k")
                .await
                .expect("get latest")
                .version_id,
            second,
            "{name}"
        );

        let (deleted, is_marker) = repo
            .delete_object_versioned("b", "k", None)
            .await
            .expect("delete without version");
        let missing = deleted.expect("delete marker model");
        assert!(is_marker, "{name}");
        assert!(missing.is_delete_marker && missing.is_latest, "{name}");
        assert_code(
            repo.get_object("b", "k").await,
            S3ErrorCode::NoSuchKey,
            name,
        );

        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list versions");
        assert_eq!(versions.len(), 2, "{name}");
        assert_eq!(markers.len(), 1, "{name}");
        assert_eq!(markers[0].version_id, missing.version_id, "{name}");

        let (removed, created) = repo
            .delete_object_versioned("b", "k", Some(&missing.version_id))
            .await
            .expect("delete marker");
        assert_eq!(
            removed.expect("removed marker").version_id,
            missing.version_id,
            "{name}"
        );
        assert!(!created, "{name}");

        let restored = repo.get_object("b", "k").await.expect("promoted object");
        assert_eq!(restored.version_id, second, "{name}");
        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list after promotion");
        assert_eq!(versions.len(), 2, "{name}");
        assert!(markers.is_empty(), "{name}");
        assert_eq!(versions.iter().filter(|r| r.is_latest).count(), 1, "{name}");

        let latest = versions
            .iter()
            .find(|r| r.is_latest)
            .expect("latest version");
        let (removed, created) = repo
            .delete_object_versioned("b", "k", Some(&latest.version_id))
            .await
            .expect("delete latest");
        assert!(!created, "{name}");
        assert!(removed.is_some(), "{name}");
        let remaining = repo
            .get_object("b", "k")
            .await
            .expect("older version is promoted");
        assert_eq!(remaining.version_id, first, "{name}");

        let (missing, created) = repo
            .delete_object_versioned("b", "k", Some("missing-version"))
            .await
            .expect("unknown version delete is idempotent");
        assert!(missing.is_none(), "{name}");
        assert!(!created, "{name}");
        assert_code(
            repo.delete_object_versioned("missing-bucket", "k", Some("v1"))
                .await,
            S3ErrorCode::NoSuchBucket,
            name,
        );
    }
}

#[tokio::test]
async fn suspended_delete_markers_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        let (numbered, _, _) = repo
            .cas_put_object("b".into(), "k".into(), write("e1"), PutCondition::None)
            .await
            .expect("put numbered version");

        repo.put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        let (null_version, _, _) = repo
            .cas_put_object("b".into(), "k".into(), write("e2"), PutCondition::None)
            .await
            .expect("put null version");
        assert_eq!(null_version, "null", "{name}");

        let (removed, created) = repo
            .delete_object_versioned("b", "k", None)
            .await
            .expect("suspended delete");
        let removed = removed.expect("removed null object");
        assert!(created, "{name}");
        assert_eq!(removed.version_id, "null", "{name}");
        assert!(!removed.is_delete_marker, "{name}");
        assert_eq!(removed.etag.as_deref(), Some("e2"), "{name}");
        assert_code(
            repo.get_object("b", "k").await,
            S3ErrorCode::NoSuchKey,
            name,
        );

        let numbered_row = repo
            .get_object_version("b", "k", &numbered)
            .await
            .expect("numbered version survives");
        assert_eq!(numbered_row.version_id, numbered, "{name}");
        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list versions");
        assert!(
            versions.iter().any(|row| row.version_id == numbered),
            "{name}"
        );
        assert_eq!(markers.len(), 1, "{name}");
        assert_eq!(markers[0].version_id, "null", "{name}");
        assert!(markers[0].is_latest, "{name}");

        let (removed, created) = repo
            .delete_object_versioned("b", "k", None)
            .await
            .expect("second suspended delete");
        let removed = removed.expect("removed null marker");
        assert!(created, "{name}");
        assert!(removed.is_delete_marker, "{name}");
        assert_eq!(removed.version_id, "null", "{name}");
        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list versions after second delete");
        assert!(
            versions.iter().any(|row| row.version_id == numbered),
            "{name}"
        );
        assert_eq!(markers.len(), 1, "{name}");
        assert_eq!(markers[0].version_id, "null", "{name}");
        assert!(markers[0].is_latest, "{name}");

        let (removed, created) = repo
            .delete_object_versioned("b", "k", Some(&numbered))
            .await
            .expect("delete numbered version");
        assert!(!created, "{name}");
        assert_eq!(
            removed.expect("removed numbered row").version_id,
            numbered,
            "{name}"
        );
        assert_code(
            repo.get_object_version("b", "k", &numbered).await,
            S3ErrorCode::NoSuchKey,
            name,
        );
        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(10))
            .await
            .expect("list final versions");
        assert!(versions.is_empty(), "{name}");
        assert_eq!(markers.len(), 1, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_match_across_backends() {
    use std::sync::Arc;

    use futures::future::join_all;

    for (name, repo) in backends().await {
        let repo = Arc::new(repo);
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");

        let puts = (0..10).map(|index| {
            let repo = Arc::clone(&repo);
            async move {
                repo.cas_put_object(
                    "b".into(),
                    "k".into(),
                    write(&format!("e{index}")),
                    PutCondition::None,
                )
                .await
            }
        });
        let results = join_all(puts).await;
        for result in &results {
            assert!(
                result.is_ok(),
                "{name}: a concurrent put must queue, not fail: {result:?}"
            );
        }

        let (versions, markers) = repo
            .list_object_versions("b", None, None, None, None, Some(20))
            .await
            .expect("list versions");
        assert!(markers.is_empty(), "{name}");
        assert_eq!(versions.len(), 10, "{name}: one row per put");
        assert_eq!(
            versions.iter().filter(|row| row.is_latest).count(),
            1,
            "{name}: exactly one latest row"
        );

        let creates = (0..10).map(|_| {
            let repo = Arc::clone(&repo);
            async move { repo.create_bucket("race".into(), None).await }
        });
        let results = join_all(creates).await;
        let created_count = results.iter().filter(|result| result.is_ok()).count();
        let existing = results
            .iter()
            .filter(|result| {
                matches!(result, Err(err) if *err.code() == S3ErrorCode::BucketAlreadyExists)
            })
            .count();
        assert_eq!(created_count, 1, "{name}: exactly one create wins");
        assert_eq!(
            existing, 9,
            "{name}: every other create reports the conflict"
        );
    }
}

#[tokio::test]
async fn cas_conditions_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        assert_code(
            repo.cas_put_object(
                "b".into(),
                "k".into(),
                write("e1"),
                PutCondition::IfMatch("e1".into()),
            )
            .await,
            S3ErrorCode::NoSuchKey,
            name,
        );

        repo.cas_put_object(
            "b".into(),
            "k".into(),
            write("e1"),
            PutCondition::IfNoneMatchAny,
        )
        .await
        .expect("create-only put");

        assert_code(
            repo.cas_put_object(
                "b".into(),
                "k".into(),
                write("e2"),
                PutCondition::IfNoneMatchAny,
            )
            .await,
            S3ErrorCode::PreconditionFailed,
            name,
        );
        assert_code(
            repo.cas_put_object(
                "b".into(),
                "k".into(),
                write("e2"),
                PutCondition::IfMatch("wrong".into()),
            )
            .await,
            S3ErrorCode::PreconditionFailed,
            name,
        );
        assert_code(
            repo.cas_put_object(
                "b".into(),
                "k".into(),
                write("e2"),
                PutCondition::IfNoneMatch("e1".into()),
            )
            .await,
            S3ErrorCode::PreconditionFailed,
            name,
        );

        repo.cas_put_object(
            "b".into(),
            "k".into(),
            write("e2"),
            PutCondition::IfMatch("e1".into()),
        )
        .await
        .expect("matching If-Match");
        repo.cas_put_object(
            "b".into(),
            "k".into(),
            write("e3"),
            PutCondition::IfNoneMatch("e1".into()),
        )
        .await
        .expect("non-matching If-None-Match");

        assert_code(
            repo.cas_put_object(
                "b".into(),
                "missing".into(),
                write("e1"),
                PutCondition::IfMatchAny,
            )
            .await,
            S3ErrorCode::NoSuchKey,
            name,
        );
    }
}

#[tokio::test]
async fn object_overwrite_releases_transaction_removed_row_blobs() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        for id in [
            "old",
            "next",
            "enabled-old",
            "enabled-new",
            "numbered",
            "suspended-old",
            "suspended-new",
            "shared",
            "race-a",
            "race-b",
        ] {
            repo.register_new_blob(id.into(), 1)
                .await
                .expect("register blob");
        }

        let mut first = write("e1");
        first.content = content_for("old");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "k".into(), first, PutCondition::None)
            .await
            .expect("put first");
        assert!(released.is_empty(), "{name}");
        assert!(!versioned, "{name}");

        let mut second = write("e2");
        second.content = content_for("next");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "k".into(), second, PutCondition::None)
            .await
            .expect("put second");
        assert_eq!(released, ["old"], "{name}");
        assert!(!versioned, "{name}");
        repo.release_blob_refs(&released)
            .await
            .expect("release old blob");
        assert_eq!(repo.blob_ref_count("old").await.expect("refs"), 0, "{name}");
        assert_eq!(
            repo.blob_ref_count("next").await.expect("refs"),
            1,
            "{name}"
        );

        repo.put_bucket_versioning("b", Some("Enabled".into()))
            .await
            .expect("enable versioning");
        let mut enabled_first = write("e1");
        enabled_first.content = content_for("enabled-old");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "ek".into(), enabled_first, PutCondition::None)
            .await
            .expect("put enabled first");
        assert!(released.is_empty(), "{name}");
        assert!(versioned, "{name}");
        let mut enabled_second = write("e2");
        enabled_second.content = content_for("enabled-new");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "ek".into(), enabled_second, PutCondition::None)
            .await
            .expect("put enabled second");
        assert!(released.is_empty(), "{name}");
        assert!(versioned, "{name}");
        assert_eq!(
            repo.blob_ref_count("enabled-old").await.expect("refs"),
            1,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("enabled-new").await.expect("refs"),
            1,
            "{name}"
        );

        let mut numbered = write("e1");
        numbered.content = content_for("numbered");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "sk".into(), numbered, PutCondition::None)
            .await
            .expect("put numbered version");
        assert!(released.is_empty(), "{name}");
        assert!(versioned, "{name}");

        repo.put_bucket_versioning("b", Some("Suspended".into()))
            .await
            .expect("suspend versioning");
        let mut suspended_old = write("e2");
        suspended_old.content = content_for("suspended-old");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "sk".into(), suspended_old, PutCondition::None)
            .await
            .expect("put suspended null");
        assert!(released.is_empty(), "{name}");
        assert!(versioned, "{name}");
        let mut suspended_new = write("e3");
        suspended_new.content = content_for("suspended-new");
        let (_, released, versioned) = repo
            .cas_put_object("b".into(), "sk".into(), suspended_new, PutCondition::None)
            .await
            .expect("replace suspended null");
        assert_eq!(released, ["suspended-old"], "{name}");
        assert!(versioned, "{name}");
        assert_eq!(
            repo.blob_ref_count("numbered").await.expect("refs"),
            1,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("suspended-new").await.expect("refs"),
            1,
            "{name}"
        );

        let mut shared = write("e1");
        shared.content = content_for("shared");
        repo.cas_put_object("b".into(), "race".into(), shared, PutCondition::None)
            .await
            .expect("put shared");
        let mut race_a = write("e2");
        race_a.content = content_for("race-a");
        let mut race_b = write("e3");
        race_b.content = content_for("race-b");
        let (a, b) = futures::future::join(
            repo.cas_put_object("b".into(), "race".into(), race_a, PutCondition::None),
            repo.cas_put_object("b".into(), "race".into(), race_b, PutCondition::None),
        )
        .await;
        let mut all_released = a.expect("race a").1;
        all_released.extend(b.expect("race b").1);
        all_released.sort();
        all_released.dedup();
        assert_eq!(all_released.len(), 2, "{name}: {all_released:?}");
        assert!(
            all_released.iter().any(|id| id == "shared"),
            "{name}: {all_released:?}"
        );
        for id in &all_released {
            repo.release_blob_refs(std::slice::from_ref(id))
                .await
                .expect("release race blob");
        }
        assert_eq!(
            repo.blob_ref_count("shared").await.expect("refs"),
            0,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("race-a").await.expect("refs")
                + repo.blob_ref_count("race-b").await.expect("refs"),
            1,
            "{name}"
        );
    }
}

#[tokio::test]
async fn complete_multipart_upload_releases_transaction_blob_ids() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.register_new_blob("old".into(), 1)
            .await
            .expect("register old");
        repo.register_new_blob("part-1".into(), 1)
            .await
            .expect("register part");
        repo.register_new_blob("dropped".into(), 1)
            .await
            .expect("register dropped");

        let mut existing = write("e1");
        existing.content = content_for("old");
        repo.cas_put_object("b".into(), "k".into(), existing, PutCondition::None)
            .await
            .expect("put existing");

        let upload_content = serde_json::json!({
            "1": {"hash": "d", "metadata_items": [{"id": "part-1", "offset": 0, "size": 1}]}
        });
        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "b".into(),
            key: "k".into(),
            upload_id: "u1".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: Some("SHA256".into()),
            checksum_type: Some("COMPOSITE".into()),
            content: upload_content.clone(),
        })
        .await
        .expect("create upload");
        let state = repo
            .get_multipart_upload_state("b", "k", "u1")
            .await
            .expect("state");
        assert_eq!(
            state.checksum_algorithm.as_deref(),
            Some("SHA256"),
            "{name}"
        );
        assert_eq!(state.checksum_type.as_deref(), Some("COMPOSITE"), "{name}");

        let mut data = write("e2");
        data.content = content_for("part-1");
        let (version_id, released, versioned) = repo
            .complete_multipart_upload(MultipartCompletion {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: "u1".into(),
                expected_content: upload_content,
                data,
                condition: PutCondition::None,
                release_ids: vec!["dropped".into()],
            })
            .await
            .expect("complete upload");
        assert_eq!(version_id, "null", "{name}");
        assert!(!versioned, "{name}");
        assert_eq!(released, ["dropped", "old"], "{name}");
        assert_eq!(repo.blob_ref_count("old").await.expect("refs"), 0, "{name}");
        assert_eq!(
            repo.blob_ref_count("dropped").await.expect("refs"),
            0,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("part-1").await.expect("refs"),
            1,
            "{name}"
        );
    }
}

#[tokio::test]
async fn multipart_stale_complete_keeps_current_state_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.register_new_blob("p1".into(), 1)
            .await
            .expect("register p1");
        repo.register_new_blob("p2".into(), 1)
            .await
            .expect("register p2");
        let stale_content = serde_json::json!({
            "1": {"hash": "d", "metadata_items": [{"id": "p1", "offset": 0, "size": 1}]}
        });
        let current_content = serde_json::json!({
            "1": {"hash": "d", "metadata_items": [{"id": "p2", "offset": 0, "size": 1}]}
        });
        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "b".into(),
            key: "k".into(),
            upload_id: "u1".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: None,
            checksum_type: None,
            content: current_content.clone(),
        })
        .await
        .expect("create upload");

        let mut data = write("e1");
        data.content = content_for("p2");
        let err = repo
            .complete_multipart_upload(MultipartCompletion {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: "u1".into(),
                expected_content: stale_content,
                data,
                condition: PutCondition::None,
                release_ids: Vec::new(),
            })
            .await
            .expect_err("a stale completion must fail");
        assert_eq!(*err.code(), S3ErrorCode::InternalError, "{name}");
        let state = repo
            .get_multipart_upload_state("b", "k", "u1")
            .await
            .expect("state survives");
        assert_eq!(state.content, current_content, "{name}");

        let released = repo
            .delete_multipart_upload_state_releasing_blobs("b", "k", "u1", |content| {
                let ids = content["1"]["metadata_items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item["id"].as_str().map(str::to_owned))
                    .collect();
                Ok(ids)
            })
            .await
            .expect("abort upload")
            .expect("upload state");
        assert_eq!(released, ["p2"], "{name}");
        assert_eq!(
            repo.blob_ref_count("p1").await.expect("p1 refs"),
            1,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("p2").await.expect("p2 refs"),
            0,
            "{name}"
        );
    }
}

#[tokio::test]
async fn multipart_complete_and_abort_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        let upload_content = serde_json::json!({
            "1": {"hash": "d", "metadata_items": [{"id": "part-1", "offset": 0, "size": 1}]}
        });

        repo.register_new_blob("part-1".into(), 1)
            .await
            .expect("register part");
        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "b".into(),
            key: "k".into(),
            upload_id: "u1".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: None,
            checksum_type: None,
            content: upload_content.clone(),
        })
        .await
        .expect("create upload");

        let (models, truncated) = repo
            .list_multipart_uploads("b", None, None, None, Some(10))
            .await
            .expect("list uploads");
        assert_eq!(models.len(), 1, "{name}");
        assert!(!truncated, "{name}");
        assert_eq!(models[0].upload_id, "u1", "{name}");
        let initiated = models[0].initiated_at.expect("initiated timestamp");
        assert_eq!(repo.get_bucket_upload_count("b").await.expect("count"), 1);

        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "b".into(),
            key: "k".into(),
            upload_id: "u1".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: None,
            checksum_type: None,
            content: upload_content.clone(),
        })
        .await
        .expect("update upload content");
        let state = repo
            .get_multipart_upload_state("b", "k", "u1")
            .await
            .expect("upload state");
        assert_eq!(state.content, upload_content, "{name}");
        assert_eq!(
            state.initiated_at,
            Some(initiated),
            "{name}: part updates keep the initiated timestamp"
        );

        let (version_id, released, _) = repo
            .complete_multipart_upload(MultipartCompletion {
                bucket: "b".into(),
                key: "k".into(),
                upload_id: "u1".into(),
                expected_content: upload_content,
                data: ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: content_for("part-1"),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                condition: PutCondition::None,
                release_ids: Vec::new(),
            })
            .await
            .expect("complete upload");
        assert_eq!(version_id, "null", "{name}");
        assert!(released.is_empty(), "{name}");
        let object = repo.get_object("b", "k").await.expect("completed object");
        assert_eq!(object.content, content_for("part-1"), "{name}");
        assert_eq!(repo.blob_ref_count("part-1").await.expect("refs"), 1);
        assert_code(
            repo.get_multipart_upload_state("b", "k", "u1").await,
            S3ErrorCode::NoSuchUpload,
            name,
        );

        repo.register_new_blob("part-2".into(), 1)
            .await
            .expect("register abort blob");
        repo.upsert_multipart_upload_state(MultipartUploadStateUpdate {
            bucket: "b".into(),
            key: "dropped".into(),
            upload_id: "u2".into(),
            content_type: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksum_algorithm: None,
            checksum_type: None,
            content: content_for("part-2"),
        })
        .await
        .expect("create aborted upload");

        let released = repo
            .delete_multipart_upload_state_releasing_blobs("b", "dropped", "u2", |content| {
                let ids = content["item"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item["id"].as_str().map(str::to_owned))
                    .collect();
                Ok(ids)
            })
            .await
            .expect("abort upload")
            .expect("upload state");
        assert_eq!(released, ["part-2"], "{name}");
        assert_eq!(repo.blob_ref_count("part-2").await.expect("refs"), 0);
        assert!(!repo.object_exists("b", "dropped").await.expect("no object"));
    }
}

#[tokio::test]
async fn blob_reference_counts_match_across_backends() {
    for (name, repo) in backends().await {
        repo.register_new_blob("b1".into(), 1)
            .await
            .expect("register blob");
        assert_eq!(repo.blob_ref_count("b1").await.expect("refs"), 1);

        repo.acquire_blob_refs(&[("b1".into(), 1)])
            .await
            .expect("acquire");
        assert_eq!(repo.blob_ref_count("b1").await.expect("refs"), 2);

        let released = repo
            .release_blob_refs(&["b1".into()])
            .await
            .expect("first release");
        assert!(released.is_empty(), "{name}");
        let released = repo
            .release_blob_refs(&["b1".into()])
            .await
            .expect("second release");
        assert_eq!(released, ["b1"], "{name}");
        assert_eq!(repo.blob_ref_count("b1").await.expect("refs"), 0);

        let claimed = repo
            .claim_released_blob_rows(&["b1".into()])
            .await
            .expect("claim");
        assert_eq!(claimed, ["b1"], "{name}");
        let again = repo
            .claim_released_blob_rows(&["b1".into()])
            .await
            .expect("claim again");
        assert!(again.is_empty(), "{name}");

        let err = repo
            .acquire_blob_refs(&[("b1".into(), 1)])
            .await
            .expect_err("a claimed blob cannot be acquired");
        assert!(
            format!("{err:?}").contains("claimed for deletion"),
            "{name}: {err:?}"
        );

        repo.restore_released_blob_rows(&["b1".into()])
            .await
            .expect("restore");
        assert_eq!(repo.blob_ref_count("b1").await.expect("refs"), 0);
        repo.acquire_blob_refs(&[("b1".into(), 1)])
            .await
            .expect("acquire after restore");

        let counts = repo
            .blob_ref_counts(&["b1".into(), "absent".into()])
            .await
            .expect("ref counts");
        assert_eq!(counts.get("b1"), Some(&1), "{name}");
        assert_eq!(counts.get("absent"), Some(&0), "{name}");

        repo.delete_released_blob_rows(&["b1".into()])
            .await
            .expect("live row stays");
        assert_eq!(repo.blob_ref_count("b1").await.expect("refs"), 1);
    }
}

#[tokio::test]
async fn blob_acquire_requires_existing_rows_and_is_atomic() {
    for (name, repo) in backends().await {
        repo.register_new_blob("live".into(), 1)
            .await
            .expect("register blob");

        let err = repo
            .acquire_blob_refs(&[("live".into(), 1), ("missing".into(), 1)])
            .await
            .expect_err("an unknown blob cannot be acquired");
        assert!(format!("{err:?}").contains("missing"), "{name}: {err:?}");

        let counts = repo
            .blob_ref_counts(&["live".into(), "missing".into()])
            .await
            .expect("ref counts");
        assert_eq!(counts.get("live"), Some(&1), "{name}");
        assert_eq!(counts.get("missing"), Some(&0), "{name}");

        repo.acquire_blob_refs(&[("live".into(), 1)])
            .await
            .expect("acquire existing blob");
        assert_eq!(
            repo.blob_ref_count("live").await.expect("refs"),
            2,
            "{name}"
        );
    }
}

#[tokio::test]
async fn publish_intents_match_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.record_publish_intent("pid-1".into(), "b".into(), "k".into(), 1)
            .await
            .expect("record intent");

        assert_code(
            repo.record_publish_intent("pid-1".into(), "b".into(), "k".into(), 1)
                .await,
            S3ErrorCode::InternalError,
            name,
        );

        let now = Utc::now();
        let pending = repo
            .pending_publish_intents(now + Duration::hours(1), 10)
            .await
            .expect("pending");
        assert_eq!(pending.len(), 1, "{name}");
        assert_eq!(pending[0].publish_id, "pid-1", "{name}");
        assert!(pending[0].resolved_at.is_none(), "{name}");

        let (published, _, _) = repo
            .publish_object_with_new_blob(
                "blob-1".into(),
                Some("pid-1"),
                "b".into(),
                "k".into(),
                ObjectWrite {
                    size: 1,
                    content_type: None,
                    etag: Some("e1".into()),
                    content: content_for("blob-1"),
                    user_metadata: serde_json::json!({}),
                    checksums: serde_json::json!({}),
                    tags: serde_json::json!([]),
                },
                PutCondition::None,
            )
            .await
            .expect("publish");
        assert_eq!(published, "null", "{name}");
        assert_eq!(repo.blob_ref_count("blob-1").await.expect("refs"), 1);
        assert!(
            repo.pending_publish_intents(now + Duration::hours(1), 10)
                .await
                .expect("pending after publish")
                .is_empty(),
            "{name}: a resolved intent is not pending"
        );

        repo.record_publish_intent("pid-2".into(), "b".into(), "k2".into(), 1)
            .await
            .expect("record intent 2");
        repo.clear_publish_intents(&["pid-1".into(), "pid-2".into()])
            .await
            .expect("clear intents");
        assert!(
            repo.pending_publish_intents(now + Duration::hours(1), 10)
                .await
                .expect("pending after clear")
                .is_empty(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn orphan_blob_reconciliation_matches_across_backends() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");

        repo.register_new_blob("orphan".into(), 1)
            .await
            .expect("register orphan");
        repo.register_new_blob("kept".into(), 1)
            .await
            .expect("register kept");
        let mut kept = write("kept-etag");
        kept.content = content_for("kept");
        repo.cas_put_object("b".into(), "kept".into(), kept, PutCondition::None)
            .await
            .expect("put kept object");
        let older_than = Utc::now() + Duration::hours(1);
        let (ids, remaining) = repo
            .orphan_blob_ids(older_than)
            .await
            .expect("orphan blob ids");
        assert_eq!(ids, ["orphan"], "{name}");
        assert!(!remaining, "{name}");
        let (claimed, remaining) = repo
            .claim_orphan_blob_rows(older_than, false)
            .await
            .expect("claim orphan rows");
        assert_eq!(claimed, ["orphan"], "{name}");
        assert!(!remaining, "{name}");
        let err = repo
            .acquire_blob_refs(&[("orphan".into(), 1)])
            .await
            .expect_err("a claimed orphan cannot be acquired");
        assert!(
            format!("{err:?}").contains("claimed for deletion"),
            "{name}: {err:?}"
        );
        repo.delete_orphan_blob_rows(&claimed, older_than)
            .await
            .expect("delete claimed orphan rows");
        assert_eq!(repo.blob_ref_count("orphan").await.expect("refs"), 0);
        assert_eq!(
            repo.blob_ref_count("kept").await.expect("refs"),
            1,
            "{name}"
        );

        repo.register_new_blob("young-live".into(), 1)
            .await
            .expect("register young live blob");
        repo.register_new_blob("young-released".into(), 1)
            .await
            .expect("register young released blob");
        repo.release_blob_refs(&["young-released".into()])
            .await
            .expect("release young blob");
        let young_than = Utc::now() - Duration::hours(1);
        let (ids, remaining) = repo
            .orphan_blob_ids(young_than)
            .await
            .expect("young rows are spared");
        assert_eq!(ids, ["young-released"], "{name}");
        assert!(!remaining, "{name}");
        let (claimed, remaining) = repo
            .claim_orphan_blob_rows(young_than, false)
            .await
            .expect("claim young released row");
        assert_eq!(claimed, ["young-released"], "{name}");
        assert!(!remaining, "{name}");
        repo.delete_orphan_blob_rows(&claimed, young_than)
            .await
            .expect("delete claimed young row");
    }
}

#[tokio::test]
async fn capped_orphan_claim_advances_across_passes() {
    for (name, repo) in backends().await {
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.register_new_blob("0-referenced".into(), 1)
            .await
            .expect("register referenced");
        let mut kept = write("kept-etag");
        kept.content = content_for("0-referenced");
        repo.cas_put_object("b".into(), "kept".into(), kept, PutCondition::None)
            .await
            .expect("put referenced object");
        for id in ["a", "b", "c"] {
            repo.register_new_blob(id.into(), 1)
                .await
                .expect("register orphan");
        }
        let older_than = Utc::now() + Duration::hours(1);
        let (first_ids, remaining) = repo
            .orphan_blob_ids_with_cap(older_than, 1)
            .await
            .expect("capped orphan ids");
        assert_eq!(first_ids, ["a"], "{name}");
        assert!(remaining, "{name}");

        for (expected, expected_more) in [("a", true), ("b", true), ("c", false)] {
            let (claimed, remaining) = repo
                .claim_orphan_blob_rows_with_cap(older_than, false, 1)
                .await
                .expect("capped claim");
            assert_eq!(claimed, [expected], "{name}");
            assert_eq!(remaining, expected_more, "{name}");
            repo.delete_orphan_blob_rows(&claimed, older_than)
                .await
                .expect("delete claimed orphan");
        }
        let (remaining_ids, remaining) = repo
            .orphan_blob_ids_with_cap(older_than, 1)
            .await
            .expect("empty capped ids");
        assert!(remaining_ids.is_empty(), "{name}");
        assert!(!remaining, "{name}");
    }
}

#[tokio::test]
async fn blob_claim_skips_changed_refs_and_active_sentinel() {
    for (name, repo) in backends().await {
        repo.register_new_blob("changing".into(), 1)
            .await
            .expect("register changing");
        repo.release_blob_refs(&["changing".into()])
            .await
            .expect("release changing");
        repo.register_new_blob("active".into(), 1)
            .await
            .expect("register active");
        repo.release_blob_refs(&["active".into()])
            .await
            .expect("release active");
        let claimed = repo
            .claim_released_blob_rows(&["active".into()])
            .await
            .expect("claim active");
        assert_eq!(claimed, ["active"], "{name}");

        let (snapshots, remaining) = repo
            .orphan_blob_snapshots(Utc::now() + Duration::hours(1))
            .await
            .expect("snapshots");
        assert_eq!(
            snapshots,
            [
                ("active".to_string(), i64::MIN),
                ("changing".to_string(), 0)
            ],
            "{name}"
        );
        assert!(!remaining, "{name}");
        repo.acquire_blob_refs(&[("changing".into(), 1)])
            .await
            .expect("acquire changed row");

        let claimed = repo
            .claim_orphan_blob_snapshot_rows(&snapshots, Utc::now() - Duration::hours(1), false)
            .await
            .expect("claim snapshot");
        assert!(claimed.is_empty(), "{name}: {claimed:?}");
        assert_eq!(
            repo.blob_ref_count("changing").await.expect("changed refs"),
            1,
            "{name}"
        );
        assert_eq!(
            repo.blob_ref_count("active").await.expect("active refs"),
            i64::MIN,
            "{name}"
        );
    }
}

#[tokio::test]
async fn stale_sentinel_orphan_is_recovered_across_backends() {
    for (name, repo) in backends().await {
        repo.register_new_blob("stale".into(), 1)
            .await
            .expect("register stale");
        repo.release_blob_refs(&["stale".into()])
            .await
            .expect("release stale");
        let claimed = repo
            .claim_released_blob_rows(&["stale".into()])
            .await
            .expect("claim stale");
        assert_eq!(claimed, ["stale"], "{name}");

        let older_than = Utc::now() + Duration::hours(1);
        let (claimed, remaining) = repo
            .claim_orphan_blob_rows(older_than, false)
            .await
            .expect("runtime claim skips stale sentinel");
        assert!(claimed.is_empty(), "{name}: {claimed:?}");
        assert!(!remaining, "{name}");
        assert_eq!(
            repo.blob_ref_count("stale").await.expect("stale refs"),
            i64::MIN,
            "{name}"
        );
        let (claimed, remaining) = repo
            .claim_orphan_blob_rows(older_than, true)
            .await
            .expect("startup claim recovers stale sentinel");
        assert_eq!(claimed, ["stale"], "{name}");
        assert!(!remaining, "{name}");
        assert_eq!(
            repo.blob_ref_count("stale").await.expect("stale refs"),
            i64::MIN,
            "{name}"
        );
        repo.delete_orphan_blob_rows(&claimed, older_than)
            .await
            .expect("delete stale sentinel");
        assert_eq!(
            repo.blob_ref_count("stale").await.expect("refs"),
            0,
            "{name}"
        );
    }
}

#[tokio::test]
async fn sqlite_repository_persists_to_a_file() {
    let path = std::env::temp_dir().join(format!("tele-s3-parity-{}.sqlite", uuid::Uuid::new_v4()));
    let path_text = path.to_str().expect("the temporary path is UTF-8");

    {
        let store = MetadataStore::open(crate::storage::DatabaseBackend::Sqlite, path_text)
            .await
            .expect("open SQLite file");
        let repo = Repository::init(store).await.expect("init repository");
        repo.create_bucket("b".into(), None)
            .await
            .expect("create bucket");
        repo.cas_put_object("b".into(), "k".into(), write("e1"), PutCondition::None)
            .await
            .expect("put object");
    }

    {
        let store = MetadataStore::open(crate::storage::DatabaseBackend::Sqlite, path_text)
            .await
            .expect("reopen SQLite file");
        let repo = Repository::init(store).await.expect("init repository");
        let object = repo.get_object("b", "k").await.expect("persisted object");
        assert_eq!(object.etag.as_deref(), Some("e1"));
        assert!(repo.bucket_exists("b").await.expect("persisted bucket"));
    }

    let _ = std::fs::remove_file(path);
}
