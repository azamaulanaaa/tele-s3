#![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
use anyhow::Context;
use aws_sdk_s3::{
    Client,
    error::ProvideErrorMetadata,
    primitives::ByteStream,
    types::{
        BucketLocationConstraint, BucketVersioningStatus, ChecksumMode, CompletedMultipartUpload,
        CompletedPart, CreateBucketConfiguration, Delete, ObjectIdentifier, Tag, Tagging,
        VersioningConfiguration,
    },
};
use config::{REGION, config};
use tokio::io::AsyncReadExt;

mod config;

#[tokio::test]
async fn test_create_bucket_and_list_bucket() -> anyhow::Result<()> {
    let config = config::<0, 0>().await?;
    let client = Client::new(&config);

    let bucket_name = "create-bucket-and-list-bucket";

    let is_exists = {
        let res = client.list_buckets().send().await.context("list bucket")?;

        res.buckets()
            .iter()
            .any(|bucket| bucket.name().is_some_and(|name| name == bucket_name))
    };
    assert!(!is_exists, "buckets should not exist before create");

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let is_exists = {
        let res = client.list_buckets().send().await.context("list bucket")?;

        res.buckets()
            .iter()
            .any(|bucket| bucket.name().is_some_and(|name| name == bucket_name))
    };
    assert!(is_exists, "buckets should exist after create");

    Ok(())
}

#[tokio::test]
async fn test_delete_bucket() -> anyhow::Result<()> {
    let config = config::<0, 0>().await?;
    let client = Client::new(&config);

    let bucket_name = "delete-bucket";

    let err = {
        let res = client.delete_bucket().bucket(bucket_name).send().await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchBucket".to_string())
    );

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .delete_bucket()
        .bucket(bucket_name)
        .send()
        .await
        .context("delete bucket")?;

    let is_exists = {
        let res = client.list_buckets().send().await.context("list bucket")?;

        res.buckets()
            .iter()
            .any(|bucket| bucket.name().is_some_and(|name| name == bucket_name))
    };
    assert!(!is_exists, "buckets should not exist after delete");

    Ok(())
}

#[tokio::test]
async fn test_head_bucket() -> anyhow::Result<()> {
    let config = config::<0, 0>().await?;
    let client = Client::new(&config);

    let bucket_name = "head-bucket";

    let err = {
        let res = client.head_bucket().bucket(bucket_name).send().await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchBucket".to_string())
    );

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let res = client
        .head_bucket()
        .bucket(bucket_name)
        .send()
        .await
        .context("head bucket")?;

    assert_eq!(res.bucket_region(), Some(REGION));

    Ok(())
}

#[tokio::test]
async fn test_put_object_and_list_objects() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "put-object-and-list-objects";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_content = "test_content";

    let objects = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects.len(), 0);

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    let objects = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].key(), Some(object_name));

    Ok(())
}

#[tokio::test]
async fn test_put_object_and_list_objects_v2() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "put-object-and-list-objects-v2";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_content = "test_content";

    let objects = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects.len(), 0);

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    let objects = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].key(), Some(object_name));

    Ok(())
}

#[tokio::test]
async fn test_put_object_and_head_object() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "put-object-and-head-objects";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_content = "test_content";

    let err = {
        let res = client
            .head_object()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    client
        .head_object()
        .bucket(bucket_name)
        .key(object_name)
        .send()
        .await
        .context("head object")?;

    Ok(())
}

#[tokio::test]
async fn test_put_object_and_get_object() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "put-object-and-get-objects";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_content = "test_content";

    let err = {
        let res = client
            .get_object()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    let output_content = {
        let res = client
            .get_object()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await
            .context("get object")?;
        let mut output_content = String::new();
        let _ = res
            .body
            .into_async_read()
            .read_to_string(&mut output_content)
            .await
            .context("read to string")?;
        output_content
    };
    assert_eq!(output_content, object_content);

    Ok(())
}

#[tokio::test]
async fn test_delete_object() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "delete-object";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_content = "test_content";

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    let _ = client
        .delete_object()
        .bucket(bucket_name)
        .key(object_name)
        .send()
        .await
        .context("delete object")?;

    let err = {
        let res = client
            .get_object()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    Ok(())
}

#[tokio::test]
async fn test_list_multipart_uploads_with_markers() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-uploads-with-markers";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    for key in ["a", "b"] {
        let _ = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key(key)
            .send()
            .await
            .context("create multipart upload")?;
    }

    // First page of one.
    let first = client
        .list_multipart_uploads()
        .bucket(bucket_name)
        .max_uploads(1)
        .send()
        .await
        .context("list first page")?;
    assert_eq!(first.uploads().len(), 1);
    assert_eq!(first.is_truncated(), Some(true));
    let next_key = first.next_key_marker().context("missing next key marker")?;
    let next_upload_id = first
        .next_upload_id_marker()
        .context("missing next upload id marker")?;

    // Second page via markers.
    let second = client
        .list_multipart_uploads()
        .bucket(bucket_name)
        .key_marker(next_key)
        .upload_id_marker(next_upload_id)
        .send()
        .await
        .context("list second page")?;
    assert_eq!(second.uploads().len(), 1);
    assert_eq!(second.is_truncated(), Some(false));
    assert_ne!(
        first.uploads()[0].upload_id(),
        second.uploads()[0].upload_id(),
        "pages must advance"
    );

    Ok(())
}

#[tokio::test]
async fn test_copy_object() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "copy-object";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test_name";
    let object_destination_name = "text_name_2";
    let object_content = "test_content";
    let copy_source = format!("{bucket_name}/{object_name}");

    let err = {
        let res = client
            .copy_object()
            .bucket(bucket_name)
            .key(object_destination_name)
            .copy_source(&copy_source)
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(object_content.as_bytes()))
        .send()
        .await
        .context("put object")?;

    let _ = client
        .copy_object()
        .bucket(bucket_name)
        .key(object_destination_name)
        .copy_source(&copy_source)
        .send()
        .await
        .context("copy object")?;

    let output_content = {
        let res = client
            .get_object()
            .bucket(bucket_name)
            .key(object_destination_name)
            .send()
            .await
            .context("get object")?;
        let mut output_content = String::new();
        let _ = res
            .body
            .into_async_read()
            .read_to_string(&mut output_content)
            .await
            .context("read to string")?;
        output_content
    };
    assert_eq!(output_content, object_content);

    Ok(())
}

#[tokio::test]
async fn test_list_objects_with_prefix() -> anyhow::Result<()> {
    let config = config::<2, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-with-prefix";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let prefix = "prefix/";
    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let objects_list = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .prefix(prefix)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects_list.len(), 1);
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_v2_with_prefix() -> anyhow::Result<()> {
    let config = config::<2, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-v2-with-prefix";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let prefix = "prefix/";
    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let objects_list = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .prefix(prefix)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        res.contents().to_owned()
    };
    assert_eq!(objects_list.len(), 1);
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_with_prefix_and_delimiter() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-with-prefix-and-delimiter";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let prefix = "prefix/";
    let common_prefix = "prefix/sub_item/";
    let delimiter = "/";
    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix/sub_item/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let (objects_list, common_prefix_list) = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .prefix(prefix)
            .delimiter(delimiter)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        (res.contents().to_owned(), res.common_prefixes().to_owned())
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    assert_eq!(
        common_prefix_list.len(),
        1,
        "length of common prefix list is not 1"
    );
    assert_eq!(common_prefix_list[0].prefix(), Some(common_prefix));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_v2_with_prefix_and_delimiter() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-v2-with-prefix-and-delimiter";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let prefix = "prefix/";
    let common_prefix = "prefix/sub_item/";
    let delimiter = "/";
    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix/sub_item/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let (objects_list, common_prefix_list) = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .prefix(prefix)
            .delimiter(delimiter)
            .max_keys(10)
            .send()
            .await
            .context("list objects")?;
        (res.contents().to_owned(), res.common_prefixes().to_owned())
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    assert_eq!(
        common_prefix_list.len(),
        1,
        "length of common prefix list is not 1"
    );
    assert_eq!(common_prefix_list[0].prefix(), Some(common_prefix));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_with_next_marker() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-with-next-marker";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix/sub_item/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let (objects_list, next_marker) = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .max_keys(1)
            .send()
            .await
            .context("list objects")?;
        (
            res.contents().to_owned(),
            res.next_marker().map(std::borrow::ToOwned::to_owned),
        )
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    let next_marker = next_marker.expect("next marker is missing");

    let objects_list = {
        let res = client
            .list_objects()
            .bucket(bucket_name)
            .max_keys(1)
            .marker(next_marker)
            .send()
            .await
            .context("list objects with marker")?;
        res.contents().to_owned()
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[1][0]));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_v2_with_continuation_token() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-v2-with-continuation-token";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix/sub_item/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let (objects_list, continuation_token) = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .max_keys(1)
            .send()
            .await
            .context("list objects")?;
        (
            res.contents().to_owned(),
            res.next_continuation_token()
                .map(std::borrow::ToOwned::to_owned),
        )
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[0][0]));

    let continuation_token = continuation_token.expect("continuation token is missing");

    let objects_list = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .max_keys(1)
            .continuation_token(continuation_token)
            .send()
            .await
            .context("list objects with continuation token")?;
        res.contents().to_owned()
    };

    assert_eq!(objects_list.len(), 1, "length of object list is not 1");
    assert_eq!(objects_list[0].key(), Some(objects_data[1][0]));

    Ok(())
}

#[tokio::test]
async fn test_list_objects_v2_with_start_after() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-objects-v2-with-start-after";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let objects_data = [
        ["prefix/item", "test_content"],
        ["prefix/sub_item/item", "test_content"],
        ["prefix_item", "test_content"],
    ];

    for &[key, content] in &objects_data {
        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key(key)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("put object")?;
    }

    let objects_list = {
        let res = client
            .list_objects_v2()
            .bucket(bucket_name)
            .max_keys(2)
            .start_after(objects_data[0][0])
            .send()
            .await
            .context("list objects with start after")?;
        res.contents().to_owned()
    };

    assert_eq!(objects_list.len(), 2, "length of object list is not 2");
    assert_eq!(objects_list[0].key(), Some(objects_data[1][0]));
    assert_eq!(objects_list[1].key(), Some(objects_data[2][0]));

    Ok(())
}

#[tokio::test]
async fn test_create_multipart_upload() -> anyhow::Result<()> {
    // 96 chunks of 64 KiB give 6 MiB of capacity. The 5 MiB part uses 80 chunks.
    // The last part uses one more chunk.
    let config = config::<96, { 64 * 1024 }>().await?;
    let client = Client::new(&config);

    let bucket_name = "multipart-upload";

    {
        let err = {
            let res = client
                .create_multipart_upload()
                .bucket("no-such-multipart-bucket")
                .key("test")
                .send()
                .await;
            res.err()
        };
        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("NoSuchBucket".to_string())
        );
    }

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test";
    // The first part is at the S3 minimum size. The last part can be short.
    let objects_content = [vec![b'a'; 5 * 1024 * 1024], b"part2".to_vec()];

    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await
            .context("create multipart upload")?;

        res.upload_id.context("missing upload id")?
    };

    let mut completed_part = CompletedMultipartUpload::builder();
    for (idx, content) in objects_content.iter().enumerate() {
        let part_number = (idx as i32) + 1;
        let res = client
            .upload_part()
            .bucket(bucket_name)
            .upload_id(&upload_id)
            .key(object_name)
            .part_number(part_number)
            .body(ByteStream::from(content.clone()))
            .send()
            .await
            .context("upload part")?;
        let e_tag = res.e_tag.context("missing part etag")?;

        completed_part = completed_part.parts(
            CompletedPart::builder()
                .part_number(part_number)
                .e_tag(e_tag)
                .build(),
        );
    }
    let completed_part = completed_part.build();

    let _ = client
        .complete_multipart_upload()
        .bucket(bucket_name)
        .upload_id(upload_id)
        .key(object_name)
        .multipart_upload(completed_part)
        .send()
        .await
        .context("complete multipart upload")?;

    Ok(())
}

#[tokio::test]
async fn test_complete_multipart_rejects_a_small_non_last_part() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "multipart-part-too-small";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key("test")
            .send()
            .await
            .context("create multipart upload")?;

        res.upload_id.context("missing upload id")?
    };

    let mut completed = CompletedMultipartUpload::builder();
    for part_number in [1, 2] {
        let res = client
            .upload_part()
            .bucket(bucket_name)
            .upload_id(&upload_id)
            .key("test")
            .part_number(part_number)
            .body(ByteStream::from_static(b"x".as_slice()))
            .send()
            .await
            .context("upload part")?;
        let e_tag = res.e_tag.context("missing part etag")?;
        completed = completed.parts(
            CompletedPart::builder()
                .part_number(part_number)
                .e_tag(e_tag)
                .build(),
        );
    }
    let completed = completed.build();

    let err = {
        let res = client
            .complete_multipart_upload()
            .bucket(bucket_name)
            .upload_id(upload_id)
            .key("test")
            .multipart_upload(completed)
            .send()
            .await;
        res.err()
    };

    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("EntityTooSmall".to_string())
    );

    Ok(())
}

#[tokio::test]
async fn test_list_parts() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-parts";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test";
    let objects_content = ["part1", "part2content"];

    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await
            .context("create multipart upload")?;

        res.upload_id.context("missing upload id")?
    };

    for (idx, content) in objects_content.iter().enumerate() {
        let part_number = (idx as i32) + 1;
        let _ = client
            .upload_part()
            .bucket(bucket_name)
            .upload_id(&upload_id)
            .key(object_name)
            .part_number(part_number)
            .body(ByteStream::from_static(content.as_bytes()))
            .send()
            .await
            .context("upload part")?;
    }

    // Full listing
    {
        let res = client
            .list_parts()
            .bucket(bucket_name)
            .key(object_name)
            .upload_id(&upload_id)
            .send()
            .await
            .context("list parts")?;

        let parts = res.parts();
        assert_eq!(parts.len(), 2, "length of parts is not 2");
        assert_eq!(parts[0].part_number(), Some(1));
        assert_eq!(parts[0].size(), Some(objects_content[0].len() as i64));
        assert_eq!(parts[1].part_number(), Some(2));
        assert_eq!(parts[1].size(), Some(objects_content[1].len() as i64));
        assert_eq!(
            res.is_truncated(),
            Some(false),
            "full listing should not be truncated"
        );
    }

    // Paginated listing
    let (is_truncated, next_marker) = {
        let res = client
            .list_parts()
            .bucket(bucket_name)
            .key(object_name)
            .upload_id(&upload_id)
            .max_parts(1)
            .send()
            .await
            .context("list parts first page")?;

        let parts = res.parts();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_number(), Some(1));

        (
            res.is_truncated(),
            res.next_part_number_marker().map(str::to_owned),
        )
    };

    assert_eq!(is_truncated, Some(true), "first page should be truncated");
    assert_eq!(
        next_marker.as_deref(),
        Some("1"),
        "next marker should be last returned part"
    );

    let second_page = {
        let res = client
            .list_parts()
            .bucket(bucket_name)
            .key(object_name)
            .upload_id(&upload_id)
            .max_parts(1)
            .part_number_marker(next_marker.unwrap())
            .send()
            .await
            .context("list parts second page")?;

        res.parts().to_owned()
    };

    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].part_number(), Some(2));

    Ok(())
}

#[tokio::test]
async fn test_list_multipart_uploads() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "list-multipart-uploads";
    let other_bucket_name = "list-multipart-uploads-other";

    for name in [bucket_name, other_bucket_name] {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(name)
            .send()
            .await
            .context("create bucket")?;
    }

    let mut created: Vec<(String, String)> = Vec::new();
    for object_name in ["a", "b"] {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await
            .context("create multipart upload")?;

        created.push((
            object_name.to_string(),
            res.upload_id.expect("missing upload id"),
        ));
    }

    let _ = client
        .create_multipart_upload()
        .bucket(other_bucket_name)
        .key("c")
        .send()
        .await
        .context("create multipart upload in other bucket")?;

    // Bucket-scoped listing
    {
        let res = client
            .list_multipart_uploads()
            .bucket(bucket_name)
            .send()
            .await
            .context("list multipart uploads")?;

        let uploads = res.uploads();
        assert_eq!(uploads.len(), 2, "length of uploads is not 2");
        assert_eq!(uploads[0].key(), Some("a"));
        assert_eq!(uploads[1].key(), Some("b"));

        for (idx, upload) in uploads.iter().enumerate() {
            assert_eq!(
                upload.upload_id(),
                Some(created[idx].1.as_str()),
                "upload id mismatch"
            );
        }
    }

    // Prefix filter
    let (prefix_uploads, is_truncated) = {
        let res = client
            .list_multipart_uploads()
            .bucket(bucket_name)
            .prefix("a")
            .send()
            .await
            .context("list multipart uploads with prefix")?;

        (res.uploads().to_owned(), res.is_truncated())
    };

    assert_eq!(prefix_uploads.len(), 1);
    assert_eq!(prefix_uploads[0].key(), Some("a"));
    assert_eq!(is_truncated, Some(false));

    // Max uploads truncation
    let is_truncated = {
        let res = client
            .list_multipart_uploads()
            .bucket(bucket_name)
            .max_uploads(1)
            .send()
            .await
            .context("list multipart uploads with max uploads")?;

        assert_eq!(res.uploads().len(), 1);
        res.is_truncated()
    };

    assert_eq!(
        is_truncated,
        Some(true),
        "should be truncated by max uploads"
    );

    Ok(())
}

#[tokio::test]
async fn test_upload_part_copy() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "upload-part-copy";
    let source_name = "source";
    let source_content = "hello world";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(source_name)
        .body(ByteStream::from_static(source_content.as_bytes()))
        .send()
        .await
        .context("put source object")?;

    // Full-object copy as a single part
    {
        let upload_id = {
            let res = client
                .create_multipart_upload()
                .bucket(bucket_name)
                .key("dest-full")
                .send()
                .await
                .context("create multipart upload")?;
            res.upload_id.context("missing upload id")?
        };

        let copy_source = format!("{bucket_name}/{source_name}");

        let e_tag = {
            let res = client
                .upload_part_copy()
                .bucket(bucket_name)
                .key("dest-full")
                .upload_id(&upload_id)
                .part_number(1)
                .copy_source(&copy_source)
                .send()
                .await
                .context("upload part copy")?;

            // Option A: the slice digest is computed by streaming the shared
            // bytes back once, so the response carries a real ETag.
            res.copy_part_result
                .and_then(|r| r.e_tag)
                .expect("shared slice should report a computed ETag")
        };

        let completed_part = CompletedPart::builder().e_tag(e_tag).part_number(1).build();

        let completed = CompletedMultipartUpload::builder()
            .parts(completed_part)
            .build();

        let _ = client
            .complete_multipart_upload()
            .bucket(bucket_name)
            .key("dest-full")
            .upload_id(upload_id)
            .multipart_upload(completed)
            .send()
            .await
            .context("complete multipart upload")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("dest-full")
            .send()
            .await
            .context("get copied object")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(
            data.into_bytes().as_ref(),
            source_content.as_bytes(),
            "full copy content mismatch"
        );
    }

    // Ranged copy: bytes 6-10 of "hello world" is "world"
    {
        let upload_id = {
            let res = client
                .create_multipart_upload()
                .bucket(bucket_name)
                .key("dest-ranged")
                .send()
                .await
                .context("create multipart upload")?;
            res.upload_id.context("missing upload id")?
        };

        let copy_source = format!("{bucket_name}/{source_name}");

        let res = client
            .upload_part_copy()
            .bucket(bucket_name)
            .key("dest-ranged")
            .upload_id(&upload_id)
            .part_number(1)
            .copy_source(&copy_source)
            .copy_source_range("bytes=6-10")
            .send()
            .await
            .context("upload ranged part copy")?;
        let e_tag = res
            .copy_part_result
            .and_then(|r| r.e_tag)
            .context("missing copied part etag")?;

        let completed_part = CompletedPart::builder().part_number(1).e_tag(e_tag).build();
        let completed = CompletedMultipartUpload::builder()
            .parts(completed_part)
            .build();

        let _ = client
            .complete_multipart_upload()
            .bucket(bucket_name)
            .key("dest-ranged")
            .upload_id(upload_id)
            .multipart_upload(completed)
            .send()
            .await
            .context("complete ranged multipart upload")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("dest-ranged")
            .send()
            .await
            .context("get ranged copy object")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(data.into_bytes().as_ref(), b"world", "range copy mismatch");
    }

    Ok(())
}

#[tokio::test]
async fn test_copied_object_survives_sibling_deletion() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "refcount-copy";
    let source_content = "hello world";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key("source")
        .body(ByteStream::from_static(source_content.as_bytes()))
        .send()
        .await
        .context("put source object")?;

    let copy_source = format!("{bucket_name}/source");

    // Deleting one alias must not corrupt the other.
    {
        let _ = client
            .copy_object()
            .bucket(bucket_name)
            .key("alias")
            .copy_source(&copy_source)
            .send()
            .await
            .context("copy object")?;

        let _ = client
            .delete_object()
            .bucket(bucket_name)
            .key("alias")
            .send()
            .await
            .context("delete alias")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("source")
            .send()
            .await
            .context("source should survive alias deletion")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(
            data.into_bytes().as_ref(),
            source_content.as_bytes(),
            "source content mismatch after sibling deletion"
        );
    }

    // Overwriting a copy must not corrupt its source either.
    {
        let _ = client
            .copy_object()
            .bucket(bucket_name)
            .key("alias")
            .copy_source(&copy_source)
            .send()
            .await
            .context("copy object again")?;

        let _ = client
            .put_object()
            .bucket(bucket_name)
            .key("alias")
            .body(ByteStream::from_static(b"replacement".as_slice()))
            .send()
            .await
            .context("overwrite alias")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("source")
            .send()
            .await
            .context("source should survive alias overwrite")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(
            data.into_bytes().as_ref(),
            source_content.as_bytes(),
            "source content mismatch after alias overwrite"
        );
    }

    // The final delete of the last reference removes the blob for good.
    {
        let _ = client
            .delete_object()
            .bucket(bucket_name)
            .key("source")
            .send()
            .await
            .context("delete source")?;

        let err = {
            let res = client
                .get_object()
                .bucket(bucket_name)
                .key("source")
                .send()
                .await;
            res.err()
        };

        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("NoSuchKey".to_string()),
            "deleted source should be gone"
        );

        // The untouched alias keeps working on its own content.
        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("alias")
            .send()
            .await
            .context("alias should survive unrelated deletion")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(data.into_bytes().as_ref(), b"replacement");
    }

    Ok(())
}

#[tokio::test]
async fn test_upload_part_copy_shares_without_harming_source() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "upload-part-copy-share";
    let source_content = "hello world";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key("source")
        .body(ByteStream::from_static(source_content.as_bytes()))
        .send()
        .await
        .context("put source object")?;

    let copy_source = format!("{bucket_name}/source");

    // Ranged copy-part into an upload that is then aborted: the source
    // must remain fully intact.
    {
        let upload_id = {
            let res = client
                .create_multipart_upload()
                .bucket(bucket_name)
                .key("dest-abort")
                .send()
                .await
                .context("create multipart upload")?;
            res.upload_id.context("missing upload id")?
        };

        let _ = client
            .upload_part_copy()
            .bucket(bucket_name)
            .key("dest-abort")
            .upload_id(&upload_id)
            .part_number(1)
            .copy_source(&copy_source)
            .copy_source_range("bytes=6-10")
            .send()
            .await
            .context("ranged part copy")?;

        let _ = client
            .abort_multipart_upload()
            .bucket(bucket_name)
            .key("dest-abort")
            .upload_id(upload_id)
            .send()
            .await
            .context("abort multipart upload")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("source")
            .send()
            .await
            .context("source should survive aborted shared copy")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(
            data.into_bytes().as_ref(),
            source_content.as_bytes(),
            "source corrupted by aborted shared copy"
        );
    }

    // Completing a ranged copy and then deleting the source: the
    // destination's shared slices must survive.
    {
        let upload_id = {
            let res = client
                .create_multipart_upload()
                .bucket(bucket_name)
                .key("dest-survives")
                .send()
                .await
                .context("create multipart upload")?;
            res.upload_id.context("missing upload id")?
        };

        let res = client
            .upload_part_copy()
            .bucket(bucket_name)
            .key("dest-survives")
            .upload_id(&upload_id)
            .part_number(1)
            .copy_source(&copy_source)
            .copy_source_range("bytes=6-10")
            .send()
            .await
            .context("ranged part copy")?;
        let e_tag = res
            .copy_part_result
            .and_then(|r| r.e_tag)
            .context("missing copied part etag")?;

        let completed = CompletedMultipartUpload::builder()
            .parts(CompletedPart::builder().part_number(1).e_tag(e_tag).build())
            .build();

        let _ = client
            .complete_multipart_upload()
            .bucket(bucket_name)
            .key("dest-survives")
            .upload_id(upload_id)
            .multipart_upload(completed)
            .send()
            .await
            .context("complete multipart upload")?;

        let _ = client
            .delete_object()
            .bucket(bucket_name)
            .key("source")
            .send()
            .await
            .context("delete source")?;

        let out = client
            .get_object()
            .bucket(bucket_name)
            .key("dest-survives")
            .send()
            .await
            .context("destination should survive source deletion")?;

        let data = out.body.collect().await.context("collect body")?;
        assert_eq!(
            data.into_bytes().as_ref(),
            b"world",
            "shared slices lost after source deletion"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_conditional_writes() -> anyhow::Result<()> {
    let config = config::<4, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "conditional-writes";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    // Seed the object and capture its ETag.
    let etag_v1 = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("k")
            .body(ByteStream::from_static(b"v1".as_slice()))
            .send()
            .await
            .context("put v1")?;
        res.e_tag.context("missing etag")?
    };

    // If-Match with the current ETag succeeds and rotates the ETag.
    let etag_v2 = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("k")
            .if_match(&etag_v1)
            .body(ByteStream::from_static(b"v2".as_slice()))
            .send()
            .await
            .context("put v2 with matching If-Match")?;
        res.e_tag.context("missing etag")?
    };

    assert_ne!(etag_v1, etag_v2, "content changed so ETag must rotate");

    // Stale If-Match is rejected.
    {
        let err = {
            let res = client
                .put_object()
                .bucket(bucket_name)
                .key("k")
                .if_match(&etag_v1)
                .body(ByteStream::from_static(b"stale".as_slice()))
                .send()
                .await;
            res.err()
        };

        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("PreconditionFailed".to_string())
        );
    }

    // If-None-Match: * creates only once.
    {
        client
            .put_object()
            .bucket(bucket_name)
            .key("fresh")
            .if_none_match("*")
            .body(ByteStream::from_static(b"first".as_slice()))
            .send()
            .await
            .context("create-only put should succeed on missing key")?;

        let err = {
            let res = client
                .put_object()
                .bucket(bucket_name)
                .key("fresh")
                .if_none_match("*")
                .body(ByteStream::from_static(b"second".as_slice()))
                .send()
                .await;
            res.err()
        };

        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("PreconditionFailed".to_string())
        );
    }

    // If-Match against a missing object reports NoSuchKey.
    {
        let err = {
            let res = client
                .put_object()
                .bucket(bucket_name)
                .key("missing")
                .if_match(&etag_v1)
                .body(ByteStream::from_static(b"x".as_slice()))
                .send()
                .await;
            res.err()
        };

        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("NoSuchKey".to_string())
        );
    }

    // Conditional completion: completing over an existing object with a
    // mismatched If-Match fails without consuming the upload.
    {
        let upload_id = {
            let res = client
                .create_multipart_upload()
                .bucket(bucket_name)
                .key("k")
                .send()
                .await
                .context("create multipart upload")?;
            res.upload_id.expect("missing upload id")
        };

        // A real part must exist for the eventual unconditional retry.
        let res = client
            .upload_part()
            .bucket(bucket_name)
            .key("k")
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"part".as_slice()))
            .send()
            .await
            .context("upload part")?;
        let e_tag = res.e_tag.context("missing part etag")?;
        let completed = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .e_tag(e_tag.clone())
                    .build(),
            )
            .build();

        let err = {
            let res = client
                .complete_multipart_upload()
                .bucket(bucket_name)
                .key("k")
                .upload_id(upload_id.clone())
                .if_match(&etag_v1)
                .multipart_upload(completed)
                .send()
                .await;
            res.err()
        };

        assert_eq!(
            err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
            Some("PreconditionFailed".to_string()),
            "stale If-Match must reject completion"
        );

        // The upload survives a rejected completion; an unconditional
        // retry succeeds.
        let completed = CompletedMultipartUpload::builder()
            .parts(CompletedPart::builder().part_number(1).e_tag(e_tag).build())
            .build();

        let _ = client
            .complete_multipart_upload()
            .bucket(bucket_name)
            .key("k")
            .upload_id(upload_id)
            .multipart_upload(completed)
            .send()
            .await
            .context("unconditional completion should succeed")?;
    }

    Ok(())
}

#[tokio::test]
async fn test_acl_stubs() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "acl-stubs";
    let object_name = "obj";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key(object_name)
        .body(ByteStream::from_static(b"data".as_slice()))
        .send()
        .await
        .context("put object")?;

    // Bucket ACL round-trip: accepted on put, canned owner + grant on get.
    let _ = client
        .put_bucket_acl()
        .bucket(bucket_name)
        .send()
        .await
        .context("put bucket acl")?;

    let bucket_acl = client
        .get_bucket_acl()
        .bucket(bucket_name)
        .send()
        .await
        .context("get bucket acl")?;

    assert!(
        bucket_acl.owner().is_some(),
        "bucket acl should carry an owner"
    );
    assert!(
        !bucket_acl.grants().is_empty(),
        "bucket acl should carry at least one grant"
    );

    // Object ACL round-trip.
    let _ = client
        .put_object_acl()
        .bucket(bucket_name)
        .key(object_name)
        .send()
        .await
        .context("put object acl")?;

    let object_acl = client
        .get_object_acl()
        .bucket(bucket_name)
        .key(object_name)
        .send()
        .await
        .context("get object acl")?;

    assert!(object_acl.owner().is_some(), "object acl should have owner");
    assert_ne!(object_acl.grants(), []);

    // ACLs against missing resources still report the right errors.
    let err = {
        let res = client
            .get_object_acl()
            .bucket(bucket_name)
            .key("no-such-object")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    let err = {
        let res = client
            .get_bucket_acl()
            .bucket("no-such-bucket")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchBucket".to_string())
    );

    Ok(())
}

#[tokio::test]
async fn test_recreate_bucket_is_idempotent() -> anyhow::Result<()> {
    let config = config::<0, 0>().await?;
    let client = Client::new(&config);

    let bucket_name = "recreate-bucket-idempotent";

    let location = BucketLocationConstraint::from(REGION);
    let cfg = || {
        CreateBucketConfiguration::builder()
            .location_constraint(location.clone())
            .build()
    };

    let _ = client
        .create_bucket()
        .create_bucket_configuration(cfg())
        .bucket(bucket_name)
        .send()
        .await
        .context("first create bucket")?;

    // Recreating an owned bucket succeeds (S3 200), no duplicate row.
    let _ = client
        .create_bucket()
        .create_bucket_configuration(cfg())
        .bucket(bucket_name)
        .send()
        .await
        .context("second create bucket")?;

    let count = {
        let res = client.list_buckets().send().await.context("list bucket")?;
        res.buckets()
            .iter()
            .filter(|bucket| bucket.name().is_some_and(|name| name == bucket_name))
            .count()
    };
    assert_eq!(count, 1, "bucket should appear exactly once");

    Ok(())
}

#[tokio::test]
async fn test_delete_bucket_blocked_by_inflight_upload() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "delete-bucket-with-upload";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key("obj")
            .send()
            .await
            .context("create multipart upload")?;
        res.upload_id.context("missing upload id")?
    };

    // In-flight uploads block deletion like pending objects do.
    let err = {
        let res = client.delete_bucket().bucket(bucket_name).send().await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("BucketNotEmpty".to_string())
    );

    // After aborting, deletion succeeds.
    let _ = client
        .abort_multipart_upload()
        .bucket(bucket_name)
        .key("obj")
        .upload_id(upload_id)
        .send()
        .await
        .context("abort multipart upload")?;

    let _ = client
        .delete_bucket()
        .bucket(bucket_name)
        .send()
        .await
        .context("delete bucket")?;

    Ok(())
}

#[tokio::test]
async fn test_object_metadata() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "object-metadata";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let assert_metadata = |metadata: &std::collections::HashMap<String, String>| {
        assert_eq!(
            metadata.get("purpose").map(String::as_str),
            Some("backup"),
            "purpose metadata mismatch"
        );
        assert_eq!(
            metadata.get("team").map(String::as_str),
            Some("infra"),
            "team metadata mismatch"
        );
    };

    // Put with user metadata.
    client
        .put_object()
        .bucket(bucket_name)
        .key("meta")
        .metadata("purpose", "backup")
        .metadata("team", "infra")
        .body(ByteStream::from_static(b"content".as_slice()))
        .send()
        .await
        .context("put with metadata")?;

    // Head echoes it back.
    let head = client
        .head_object()
        .bucket(bucket_name)
        .key("meta")
        .send()
        .await
        .context("head object")?;
    assert_metadata(&head.metadata.clone().unwrap_or_default());

    // Get echoes it back too.
    let out = client
        .get_object()
        .bucket(bucket_name)
        .key("meta")
        .send()
        .await
        .context("get object")?;
    assert_metadata(&out.metadata.clone().unwrap_or_default());

    // CopyObject carries metadata to the destination by default.
    client
        .copy_object()
        .bucket(bucket_name)
        .key("meta-copy")
        .copy_source(format!("{bucket_name}/meta"))
        .send()
        .await
        .context("copy object")?;

    let copied = client
        .get_object()
        .bucket(bucket_name)
        .key("meta-copy")
        .send()
        .await
        .context("get copied object")?;
    assert_metadata(&copied.metadata.clone().unwrap_or_default());

    // Multipart uploads replay CreateMultipartUpload metadata onto the
    // completed object.
    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key("mpu-meta")
            .metadata("origin", "mpu")
            .send()
            .await
            .context("create multipart upload")?;
        res.upload_id.context("missing upload id")?
    };

    let res = client
        .upload_part()
        .bucket(bucket_name)
        .key("mpu-meta")
        .upload_id(&upload_id)
        .part_number(1)
        .body(ByteStream::from_static(b"part".as_slice()))
        .send()
        .await
        .context("upload part")?;
    let e_tag = res.e_tag.context("missing part etag")?;

    let completed = CompletedMultipartUpload::builder()
        .parts(CompletedPart::builder().part_number(1).e_tag(e_tag).build())
        .build();

    let _ = client
        .complete_multipart_upload()
        .bucket(bucket_name)
        .key("mpu-meta")
        .upload_id(upload_id)
        .multipart_upload(completed)
        .send()
        .await
        .context("complete multipart upload")?;

    let mpu_out = client
        .get_object()
        .bucket(bucket_name)
        .key("mpu-meta")
        .send()
        .await
        .context("get completed multipart object")?;

    assert_eq!(
        mpu_out
            .metadata
            .clone()
            .unwrap_or_default()
            .get("origin")
            .map(String::as_str),
        Some("mpu"),
        "multipart metadata not replayed"
    );

    Ok(())
}

#[tokio::test]
async fn test_object_tagging() -> anyhow::Result<()> {
    let config = config::<1, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "object-tagging";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key("tagged")
        .body(ByteStream::from_static(b"data".as_slice()))
        .send()
        .await
        .context("put object")?;

    // Put two tags.
    client
        .put_object_tagging()
        .bucket(bucket_name)
        .key("tagged")
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("env").value("prod").build().unwrap())
                .tag_set(Tag::builder().key("team").value("infra").build().unwrap())
                .build()
                .unwrap(),
        )
        .send()
        .await
        .context("put object tagging")?;

    let tags = client
        .get_object_tagging()
        .bucket(bucket_name)
        .key("tagged")
        .send()
        .await
        .context("get object tagging")?
        .tag_set;

    assert_eq!(tags.len(), 2, "expected two tags");
    assert_eq!(tags[0].key, "env");
    assert_eq!(tags[0].value, "prod");
    assert_eq!(tags[1].key, "team");
    assert_eq!(tags[1].value, "infra");

    // Delete clears the set.
    client
        .delete_object_tagging()
        .bucket(bucket_name)
        .key("tagged")
        .send()
        .await
        .context("delete object tagging")?;

    let tags = client
        .get_object_tagging()
        .bucket(bucket_name)
        .key("tagged")
        .send()
        .await
        .context("get object tagging after delete")?
        .tag_set;

    assert!(tags.is_empty(), "tags should be empty after delete");

    // Missing objects report NoSuchKey.
    let err = {
        let res = client
            .get_object_tagging()
            .bucket(bucket_name)
            .key("no-such-object")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    Ok(())
}

#[tokio::test]
async fn test_checksum_echo() -> anyhow::Result<()> {
    // sha256("data") and sha1("data"), standard base64.
    const SHA256_DATA: &str = "Om6weQ85rIfJTzhWst0sXREOaBFgImGpqSPTuyOtyLc=";
    const SHA1_DATA: &str = "oXyaqmHoChv3HQ2FCvTluqmAC70=";

    // Two slots: the good object plus one spare for the rejected BadDigest
    // write (its backend blob is allocated before verification fails).
    let config = config::<2, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "checksum-echo";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let put_out = client
        .put_object()
        .bucket(bucket_name)
        .key("with-checksum")
        .body(ByteStream::from_static(b"data".as_slice()))
        .content_length(4)
        .checksum_sha256(SHA256_DATA)
        .checksum_sha1(SHA1_DATA)
        .send()
        .await
        .context("put object with checksums")?;

    assert_eq!(put_out.checksum_sha256(), Some(SHA256_DATA));
    assert_eq!(put_out.checksum_sha1(), Some(SHA1_DATA));

    let head_out = client
        .head_object()
        .bucket(bucket_name)
        .key("with-checksum")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .context("head object")?;

    assert_eq!(head_out.checksum_sha256(), Some(SHA256_DATA));
    assert_eq!(head_out.checksum_sha1(), Some(SHA1_DATA));

    client
        .get_object()
        .bucket(bucket_name)
        .key("with-checksum")
        .send()
        .await
        .context("get object")?
        .body
        .collect()
        .await
        .context("collect body")?;

    let get_out = client
        .get_object()
        .bucket(bucket_name)
        .key("with-checksum")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .context("get object")?;

    assert_eq!(get_out.checksum_sha256(), Some(SHA256_DATA));
    drop(get_out);

    // Metadata-level copy carries checksums to the destination.
    client
        .copy_object()
        .bucket(bucket_name)
        .key("copied")
        .copy_source(format!("{bucket_name}/with-checksum"))
        .send()
        .await
        .context("copy object")?;

    let head_copied = client
        .head_object()
        .bucket(bucket_name)
        .key("copied")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .context("head copied object")?;

    assert_eq!(head_copied.checksum_sha256(), Some(SHA256_DATA));

    // Malformed base64 is rejected.
    let err = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("bad-b64")
            .body(ByteStream::from_static(b"data".as_slice()))
            .content_length(4)
            .checksum_sha256("!!!not-base64!!!")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("InvalidRequest".to_string())
    );

    // Valid base64 but wrong digest length is rejected ("AAAA" is 3 bytes).
    let err = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("bad-len")
            .body(ByteStream::from_static(b"data".as_slice()))
            .content_length(4)
            .checksum_sha256("AAAA")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("InvalidRequest".to_string())
    );

    // Correct length but wrong digest is BadDigest and must not store.
    let err = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("bad-digest")
            .body(ByteStream::from_static(b"data".as_slice()))
            .content_length(4)
            .checksum_sha256("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("BadDigest".to_string())
    );

    let head_missing = client
        .head_object()
        .bucket(bucket_name)
        .key("bad-digest")
        .send()
        .await
        .err();
    assert_eq!(
        head_missing.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    Ok(())
}

#[tokio::test]
async fn test_upload_part_checksum_verification() -> anyhow::Result<()> {
    // sha256("part1"), standard base64.
    const SHA256_PART1: &str = "WeCjzHoMRflnNb8fBjJduQtLt0LyV98StrGN89ISZJk=";

    // Three slots: the good part plus one spare for the rejected BadDigest
    // part (its backend blob is allocated before verification fails).
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "upload-part-checksum";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    let object_name = "test";

    let upload_id = {
        let res = client
            .create_multipart_upload()
            .bucket(bucket_name)
            .key(object_name)
            .send()
            .await
            .context("create multipart upload")?;

        res.upload_id.context("missing upload id")?
    };

    // Correct checksum is echoed back.
    let part_out = client
        .upload_part()
        .bucket(bucket_name)
        .key(object_name)
        .upload_id(&upload_id)
        .part_number(1)
        .body(ByteStream::from_static(b"part1".as_slice()))
        .checksum_sha256(SHA256_PART1)
        .send()
        .await
        .context("upload part with checksum")?;

    assert_eq!(part_out.checksum_sha256(), Some(SHA256_PART1));

    // Correct length but wrong digest is BadDigest and must not store.
    let err = {
        let res = client
            .upload_part()
            .bucket(bucket_name)
            .key(object_name)
            .upload_id(&upload_id)
            .part_number(2)
            .body(ByteStream::from_static(b"part1".as_slice()))
            .checksum_sha256("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("BadDigest".to_string())
    );

    // Only the good part is listed.
    let listed = client
        .list_parts()
        .bucket(bucket_name)
        .key(object_name)
        .upload_id(&upload_id)
        .send()
        .await
        .context("list parts")?;

    assert_eq!(listed.parts().len(), 1);
    assert_eq!(listed.parts()[0].part_number(), Some(1));

    Ok(())
}

#[tokio::test]
async fn test_metadata_replaced_on_overwrite() -> anyhow::Result<()> {
    // Two slots: the replacement is ingested before the previous
    // version's blob is released.
    let config = config::<2, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "metadata-overwrite";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    client
        .put_object()
        .bucket(bucket_name)
        .key("k")
        .body(ByteStream::from_static(b"data".as_slice()))
        .content_length(4)
        .metadata("old", "value")
        .send()
        .await
        .context("put v1")?;

    client
        .put_object()
        .bucket(bucket_name)
        .key("k")
        .body(ByteStream::from_static(b"data".as_slice()))
        .content_length(4)
        .metadata("new", "value")
        .send()
        .await
        .context("put v2")?;

    let head = client
        .head_object()
        .bucket(bucket_name)
        .key("k")
        .send()
        .await
        .context("head after overwrite")?;

    let metadata = head
        .metadata()
        .expect("overwrite should carry a metadata map");

    assert!(
        metadata.contains_key("new"),
        "overwritten object must carry the new metadata"
    );
    assert!(
        !metadata.contains_key("old"),
        "stale metadata from the previous version must not survive"
    );

    Ok(())
}

#[tokio::test]
async fn test_versioned_delete_marker_read_is_method_not_allowed() -> anyhow::Result<()> {
    let config = config::<4, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "delete-marker-read";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;

        let versioning = VersioningConfiguration::builder()
            .status(BucketVersioningStatus::Enabled)
            .build();

        client
            .put_bucket_versioning()
            .bucket(bucket_name)
            .versioning_configuration(versioning)
            .send()
            .await
            .context("enable versioning")?;
    }

    client
        .put_object()
        .bucket(bucket_name)
        .key("k")
        .body(ByteStream::from_static(b"v1".as_slice()))
        .send()
        .await
        .context("put v1")?;

    // Deleting without a version id creates a delete marker.
    let marker_version_id = {
        let res = client
            .delete_object()
            .bucket(bucket_name)
            .key("k")
            .send()
            .await
            .context("delete")?;
        res.version_id.context("missing delete marker version id")?
    };

    // Addressing the delete marker by version must be 405, not a 200
    // serving the marker's empty content.
    let res = client
        .get_object()
        .bucket(bucket_name)
        .key("k")
        .version_id(marker_version_id.clone())
        .send()
        .await;
    assert!(res.is_err(), "GET on delete marker version should fail");
    if let Err(e) = res {
        let code = e.as_service_error().and_then(|se| se.code()).unwrap_or("");
        assert!(
            code.contains("MethodNotAllowed"),
            "expected MethodNotAllowed, got {code}"
        );
    }

    let res = client
        .head_object()
        .bucket(bucket_name)
        .key("k")
        .version_id(marker_version_id)
        .send()
        .await;
    assert!(res.is_err(), "HEAD on delete marker version should fail");
    if let Err(e) = res {
        let code = e.as_service_error().and_then(|se| se.code()).unwrap_or("");
        assert!(
            code.contains("MethodNotAllowed"),
            "expected MethodNotAllowed, got {code}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_delete_objects_reports_per_key_errors() -> anyhow::Result<()> {
    let config = config::<4, 1024>().await?;
    let client = Client::new(&config);

    // Bulk delete against a bucket that does not exist must report per-key
    // errors instead of misreporting the keys as deleted (error swallowing).
    let res = client
        .delete_objects()
        .bucket("delete-objects-no-such-bucket")
        .delete(
            Delete::builder()
                .objects(ObjectIdentifier::builder().key("k").build()?)
                .build()?,
        )
        .send()
        .await
        .context("delete objects")?;

    assert!(
        !res.errors().is_empty(),
        "expected per-key errors, got none"
    );
    assert!(
        res.errors()
            .iter()
            .any(|e| e.code() == Some("NoSuchBucket")),
        "expected NoSuchBucket error, got {:?}",
        res.errors().iter().map(|e| e.code()).collect::<Vec<_>>()
    );
    assert!(
        res.deleted().is_empty(),
        "failed keys must not be reported as deleted"
    );

    Ok(())
}

#[tokio::test]
async fn test_put_object_tagging_header_preserved() -> anyhow::Result<()> {
    let config = config::<3, 1024>().await?;
    let client = Client::new(&config);

    let bucket_name = "put-tagging-header";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    // Tags sent on PutObject must stick without a separate tagging call.
    let _ = client
        .put_object()
        .bucket(bucket_name)
        .key("tagged")
        .body(ByteStream::from_static(b"data".as_slice()))
        .tagging("env=prod&team=infra")
        .send()
        .await
        .context("put object with tagging")?;

    let tags = client
        .get_object_tagging()
        .bucket(bucket_name)
        .key("tagged")
        .send()
        .await
        .context("get object tagging")?
        .tag_set;

    assert_eq!(tags.len(), 2, "expected two tags, got {tags:?}");
    assert_eq!(tags[0].key, "env");
    assert_eq!(tags[0].value, "prod");
    assert_eq!(tags[1].key, "team");
    assert_eq!(tags[1].value, "infra");

    // CopyObject defaults to TaggingDirective COPY.
    let _ = client
        .copy_object()
        .bucket(bucket_name)
        .key("copied")
        .copy_source(format!("{bucket_name}/tagged"))
        .send()
        .await
        .context("copy object")?;

    let tags = client
        .get_object_tagging()
        .bucket(bucket_name)
        .key("copied")
        .send()
        .await
        .context("get copied tagging")?
        .tag_set;
    assert_eq!(tags.len(), 2, "copy should carry tags, got {tags:?}");

    // REPLACE swaps the set.
    let _ = client
        .copy_object()
        .bucket(bucket_name)
        .key("replaced")
        .copy_source(format!("{bucket_name}/tagged"))
        .tagging_directive("REPLACE".into())
        .tagging("solo=yes")
        .send()
        .await
        .context("copy with replace")?;

    let tags = client
        .get_object_tagging()
        .bucket(bucket_name)
        .key("replaced")
        .send()
        .await
        .context("get replaced tagging")?
        .tag_set;
    assert_eq!(tags.len(), 1, "replace should swap tags, got {tags:?}");
    assert_eq!(tags[0].key, "solo");

    Ok(())
}

#[tokio::test]
async fn test_put_object_over_backend_capacity_rejected() -> anyhow::Result<()> {
    // One 1-byte slot: a 2-byte object cannot fit.
    let config = config::<1, 1>().await?;
    let client = Client::new(&config);

    let bucket_name = "over-capacity";

    {
        let location = BucketLocationConstraint::from(REGION);
        let cfg = CreateBucketConfiguration::builder()
            .location_constraint(location)
            .build();

        let _ = client
            .create_bucket()
            .create_bucket_configuration(cfg)
            .bucket(bucket_name)
            .send()
            .await
            .context("create bucket")?;
    }

    // Backend capacity errors surface as EntityTooLarge, not 500.
    let err = {
        let res = client
            .put_object()
            .bucket(bucket_name)
            .key("too-big")
            .body(ByteStream::from_static(b"12"))
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("EntityTooLarge".to_string())
    );

    // Nothing was stored.
    let err = {
        let res = client
            .get_object()
            .bucket(bucket_name)
            .key("too-big")
            .send()
            .await;
        res.err()
    };
    assert_eq!(
        err.and_then(|e| e.code().map(std::borrow::ToOwned::to_owned)),
        Some("NoSuchKey".to_string())
    );

    Ok(())
}
