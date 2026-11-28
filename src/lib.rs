//! S3-compatible gateway backed by Telegram.

/// Admin endpoints.
pub mod admin;
/// Storage backends.
pub mod backend;
/// S3 API implementation.
pub mod s3;
/// Shared metadata store with redb, SQLite, and PostgreSQL backends.
pub mod storage;
