//! Shared metadata store.
//!
//! A [`MetadataStore`](crate::storage::MetadataStore) owns one database. It is
//! either a redb file or a SQL database (SQLite or PostgreSQL). The S3
//! repository and the Telegram session store both clone the same handle. A
//! clone is cheap.
//!
//! redb is synchronous. The S3 repository wraps every redb operation in
//! [`tokio::task::spawn_blocking`]. The code never holds a transaction across
//! an `.await`. The session store uses direct operations for its synchronous
//! trait methods and `spawn_blocking` for its asynchronous methods.
//!
//! Row values in redb are JSON documents. Table keys are ordered, so prefix and
//! range scans stay possible.

use std::{path::Path, sync::Arc};

#[cfg(feature = "sqlite")]
use std::time::Duration;

#[cfg(any(feature = "sqlite", feature = "postgres"))]
use sea_orm::{
    ConnectOptions, Database as SeaOrmDatabase, DatabaseConnection, DatabaseTransaction, DbBackend,
    DbErr, TransactionTrait,
};

#[cfg(feature = "postgres")]
use sea_orm::ConnectionTrait;

#[cfg(feature = "sqlite")]
use sea_orm::{SqliteTransactionMode, TransactionOptions};

#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

use chrono::{DateTime, Utc};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// Bucket rows, keyed by bucket name.
pub(crate) const BUCKETS: TableDefinition<&str, &[u8]> = TableDefinition::new("buckets");

/// Object rows, keyed by `(bucket, key, version id)`.
pub(crate) const OBJECTS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("objects");

/// Latest version id for each `(bucket, key)`.
pub(crate) const LATEST: TableDefinition<(&str, &str), &str> = TableDefinition::new("latest");

/// Object version index. The key orders by bucket, key, newest timestamp
/// first, and version id. The value is empty.
pub(crate) const VERSIONS: TableDefinition<(&str, &str, u64, &str), ()> =
    TableDefinition::new("object_versions");

/// In-progress multipart uploads, keyed by `(bucket, key, upload id)`.
pub(crate) const MULTIPART: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("multipart");

/// Blob rows, keyed by blob id.
pub(crate) const BLOBS: TableDefinition<&str, &[u8]> = TableDefinition::new("blobs");

/// Publish intent rows, keyed by publish id.
pub(crate) const PUBLISH_INTENTS: TableDefinition<&str, &[u8]> =
    TableDefinition::new("publish_intents");

/// Pending publish intents, keyed by creation time and publish id.
pub(crate) const PUBLISH_INTENT_DUE: TableDefinition<(i64, &str), ()> =
    TableDefinition::new("publish_intent_due");

/// Home datacentre row. The singleton key is `0`.
pub(crate) const DC_HOME: TableDefinition<u8, &[u8]> = TableDefinition::new("session_dc_home");

/// Datacentre option rows, keyed by datacentre id.
pub(crate) const DC_OPTIONS: TableDefinition<i32, &[u8]> =
    TableDefinition::new("session_dc_options");

/// Peer info rows, keyed by dialog id.
pub(crate) const PEER_INFO: TableDefinition<i64, &[u8]> = TableDefinition::new("session_peer_info");

/// Update state row. The singleton key is `0`.
pub(crate) const UPDATE_STATE: TableDefinition<u8, &[u8]> =
    TableDefinition::new("session_update_state");

/// Channel update state rows, keyed by channel peer id.
pub(crate) const CHANNEL_STATE: TableDefinition<i64, &[u8]> =
    TableDefinition::new("session_channel_state");

/// A bucket row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BucketRow {
    /// Bucket name.
    pub id: String,
    /// Region recorded at creation.
    pub region: Option<String>,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Versioning state. `Some("Enabled")` or `Some("Suspended")` when set.
    pub versioning_status: Option<String>,
}

/// An object version row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ObjectRow {
    /// Bucket that holds the object.
    pub bucket_id: String,
    /// Object key.
    pub id: String,
    /// Version id. `"null"` for an unversioned bucket.
    pub version_id: String,
    /// Whether this row is the latest version of its key.
    pub is_latest: bool,
    /// Whether this row is a delete marker.
    pub is_delete_marker: bool,
    /// Object size in bytes.
    pub size: u32,
    /// Last modification time.
    pub last_modified: DateTime<Utc>,
    /// Stored content type.
    pub content_type: Option<String>,
    /// Stored entity tag.
    pub etag: Option<String>,
    /// `x-amz-meta-*` map.
    pub user_metadata: serde_json::Value,
    /// Object tag set.
    pub tags: serde_json::Value,
    /// Client-provided checksums.
    pub checksums: serde_json::Value,
    /// Blob layout document.
    pub content: serde_json::Value,
}

/// A multipart upload state row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MultipartUploadRow {
    /// Bucket that holds the upload.
    pub bucket_id: String,
    /// Object key the upload will write.
    pub object_id: String,
    /// Upload id.
    pub upload_id: String,
    /// Content type captured at creation.
    pub content_type: Option<String>,
    /// `x-amz-meta-*` map captured at creation.
    pub user_metadata: serde_json::Value,
    /// Tag set captured at creation.
    pub tags: Option<serde_json::Value>,
    /// Checksum algorithm captured at creation.
    #[serde(default)]
    pub checksum_algorithm: Option<String>,
    /// Checksum mode captured at creation.
    #[serde(default)]
    pub checksum_type: Option<String>,
    /// Time the upload was initiated.
    #[serde(default)]
    pub initiated_at: Option<DateTime<Utc>>,
    /// Part layout document.
    pub content: serde_json::Value,
}

/// A blob row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BlobRow {
    /// Blob id.
    pub id: String,
    /// Blob size in bytes.
    pub size: u32,
    /// Number of metadata references.
    pub refs: i64,
    /// Creation time.
    pub created_at: DateTime<Utc>,
}

/// A publish intent row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PublishIntentRow {
    /// Identifier the backend publishes under.
    pub publish_id: String,
    /// Bucket the object was written for.
    pub bucket_id: String,
    /// Key the object was written for.
    pub object_id: String,
    /// Declared object length.
    pub size: u32,
    /// Backend key. `None` while the intent is pending.
    pub blob_id: Option<String>,
    /// When the code attempted the write.
    pub created_at: DateTime<Utc>,
    /// When the reconciler last attempted to settle the intent.
    #[serde(default)]
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// When the backend confirmed the publish. `None` means pending.
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Scheduling time of a publish intent.
///
/// A never-attempted intent is scheduled by its creation time. An attempted
/// intent is scheduled by its last attempt, so failed intents rotate behind
/// newer work.
pub(crate) fn publish_intent_scheduled_at(row: &PublishIntentRow) -> DateTime<Utc> {
    row.last_attempt_at.unwrap_or(row.created_at)
}

/// Home datacentre row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DcHomeRow {
    /// Datacentre id.
    pub dc_id: i32,
}

/// Datacentre option row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DcOptionRow {
    /// Datacentre id.
    pub dc_id: i32,
    /// IPv4 address text.
    pub ipv4: String,
    /// IPv6 address text.
    pub ipv6: String,
    /// Authentication key bytes.
    pub auth_key: Option<Vec<u8>>,
}

/// Peer info row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PeerInfoRow {
    /// Dialog id.
    pub peer_id: i64,
    /// Peer access hash.
    pub hash: Option<i64>,
    /// Peer subtype bits.
    pub subtype: Option<u8>,
}

/// Update state row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct UpdateStateRow {
    /// Primary update state.
    pub pts: i32,
    /// Secondary update state.
    pub qts: i32,
    /// Update date.
    pub date: i32,
    /// Update sequence.
    pub seq: i32,
}

/// Channel update state row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ChannelStateRow {
    /// Channel peer id.
    pub peer_id: i64,
    /// Channel update state.
    pub pts: i32,
}

/// Error from the metadata store.
///
/// The public constructors in this module and [`crate::s3::TeleS3::init`]
/// return this type. Match on its variants to handle a failed open.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// redb cannot open or read the database.
    #[error("database: {0}")]
    Database(#[from] redb::DatabaseError),
    /// redb cannot start a transaction.
    #[error("transaction: {0}")]
    Transaction(#[from] redb::TransactionError),
    /// redb cannot open a table.
    #[error("table: {0}")]
    Table(#[from] redb::TableError),
    /// redb cannot access storage.
    #[error("storage: {0}")]
    Storage(#[from] redb::StorageError),
    /// redb cannot commit a transaction.
    #[error("commit: {0}")]
    Commit(#[from] redb::CommitError),
    /// The code cannot convert a row to or from JSON.
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// A blocking task failed before it returned a result.
    #[error("blocking task: {0}")]
    Join(#[from] tokio::task::JoinError),
    /// A SQL operation failed.
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    #[error("SQL: {0}")]
    Sql(#[from] DbErr),
    /// redb cannot open the file at `path`.
    #[error("cannot open redb database at {path}: {source}")]
    OpenRedb {
        /// Path that redb cannot open.
        path: String,
        /// Cause reported by redb.
        #[source]
        source: redb::DatabaseError,
    },
    /// SQLite cannot open the file at `path`.
    #[cfg(feature = "sqlite")]
    #[error("cannot open SQLite database at {path}: {source}")]
    OpenSqlite {
        /// Path that SQLite cannot open.
        path: String,
        /// Cause reported by `SeaORM`.
        #[source]
        source: DbErr,
    },
    /// PostgreSQL rejected the connection.
    ///
    /// The URL stays out of the message. It can hold a password.
    #[cfg(feature = "postgres")]
    #[error("cannot open PostgreSQL database: {source}")]
    OpenPostgres {
        /// Cause reported by `SeaORM`.
        #[source]
        source: DbErr,
    },
    /// The build omits the requested backend.
    #[error(
        "database backend \"{backend}\" is not available: this build has no \"{backend}\" feature"
    )]
    BackendUnavailable {
        /// Name of the backend that this build does not include.
        backend: &'static str,
    },
    /// A SQL connection was requested for the redb backend.
    #[error("the redb backend does not open a SQL connection")]
    NotSql,
}

/// A failure point that tests can trigger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Fail a bucket read.
    BucketRead,
    /// Fail an object read.
    ObjectRead,
    /// Fail a blob reference release.
    BlobRelease,
    /// Fail a blob cleanup claim after the reference release.
    BlobCleanup,
    /// Fail a multipart state delete.
    StateDelete,
    /// Fail a publish intent update.
    PublishIntentUpdate,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct Faults {
    flags: [AtomicBool; 6],
    fail_blob_insert: std::sync::Mutex<Option<String>>,
}

/// The metadata database backend.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseBackend {
    /// The redb file backend. This is the default.
    Redb,
    /// The SQLite backend. The build must include the `sqlite` feature.
    Sqlite,
    /// The PostgreSQL backend. The build must include the `postgres` feature.
    Postgres,
}

impl DatabaseBackend {
    /// Parse a backend name.
    ///
    /// The parser ignores case and surrounding whitespace. It accepts
    /// `postgres` and `postgresql`. It returns `None` for an unknown name.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "redb" => Some(Self::Redb),
            "sqlite" => Some(Self::Sqlite),
            "postgres" | "postgresql" => Some(Self::Postgres),
            _ => None,
        }
    }

    /// The name this backend has in the configuration.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Redb => "redb",
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }
}

/// How long a SQLite writer waits for the write lock.
#[cfg(feature = "sqlite")]
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(10);

/// The connection pool size for a SQL backend. Readers can use every
/// connection.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
const SQL_MAX_CONNECTIONS: u32 = 16;

/// Build the connection options that both SQL backends share.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
fn sql_connect_options(url: String) -> ConnectOptions {
    let mut options = ConnectOptions::new(url);
    options
        .max_connections(SQL_MAX_CONNECTIONS)
        .min_connections(1);

    options
}

/// Build SQLite connection options for `url`.
#[cfg(feature = "sqlite")]
fn sqlite_connect_options(url: String) -> ConnectOptions {
    sqlite_options_with(url, None)
}

/// Build SQLite connection options for a filesystem path.
#[cfg(feature = "sqlite")]
fn sqlite_path_connect_options(path: &str) -> ConnectOptions {
    sqlite_options_with("sqlite::memory:".to_string(), Some(path.to_string()))
}

#[cfg(feature = "sqlite")]
fn sqlite_options_with(url: String, filename: Option<String>) -> ConnectOptions {
    let mut options = sql_connect_options(url);
    options.map_sqlx_sqlite_opts(move |opts| {
        let opts = opts
            .journal_mode(sea_orm::sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(SQLITE_BUSY_TIMEOUT)
            .synchronous(sea_orm::sqlx::sqlite::SqliteSynchronous::Normal);
        match &filename {
            Some(path) => opts
                .filename(path.as_str())
                .create_if_missing(true)
                .in_memory(false)
                .shared_cache(false),
            None => opts,
        }
    });

    options
}

/// Start a write transaction that takes the SQLite write lock at once.
///
/// A deferred transaction reads before it writes. Two writers can then both
/// read, and one fails when it upgrades its lock. `BEGIN IMMEDIATE` takes the
/// lock before the first statement, so writers wait in the busy timeout instead.
#[cfg(feature = "sqlite")]
async fn begin_immediate(db: &DatabaseConnection) -> Result<DatabaseTransaction, DbErr> {
    db.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
        ..TransactionOptions::default()
    })
    .await
}

/// Start a write transaction for the connection's backend.
///
/// SQLite uses `BEGIN IMMEDIATE`, so the write lock is held before the first
/// statement. PostgreSQL uses a plain transaction. Its writers serialize on
/// [`lock_object_key`] instead of on the transaction itself.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) async fn begin_write(db: &DatabaseConnection) -> Result<DatabaseTransaction, DbErr> {
    #[cfg(feature = "sqlite")]
    if db.get_database_backend() == DbBackend::Sqlite {
        return begin_immediate(db).await;
    }

    db.begin().await
}

/// Serialize bucket deletion against bucket-scoped writers on PostgreSQL.
///
/// The lock uses its own namespace. Callers take this lock before any
/// multipart upload or object key lock. SQLite already holds a database-wide
/// write lock, so this function does nothing there.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) async fn lock_bucket(txn: &DatabaseTransaction, bucket: &str) -> Result<(), DbErr> {
    #[cfg(feature = "postgres")]
    if txn.get_database_backend() == DbBackend::Postgres {
        let bucket = format!("bucket:{bucket}");
        txn.execute_raw(sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            [bucket.into()],
        ))
        .await?;

        return Ok(());
    }

    let _ = (txn, bucket);
    Ok(())
}

/// Serialize writers for one object key on PostgreSQL.
///
/// A plain PostgreSQL transaction does not prevent two writers from reading
/// the same latest row and then both inserting a latest row. A transaction
/// advisory lock makes the second writer wait until the first commits. The
/// lock key is a hash of `bucket/key`, so unrelated keys still run in
/// parallel. Callers take [`lock_bucket`] before this lock. SQLite already
/// holds a database-wide write lock, so this function does nothing there.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) async fn lock_object_key(
    txn: &DatabaseTransaction,
    bucket: &str,
    key: &str,
) -> Result<(), DbErr> {
    #[cfg(feature = "postgres")]
    if txn.get_database_backend() == DbBackend::Postgres {
        let object = format!("{bucket}/{key}");
        txn.execute_raw(sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            [object.into()],
        ))
        .await?;

        return Ok(());
    }

    let _ = (txn, bucket, key);
    Ok(())
}

/// Serialize multipart state changes for one upload on PostgreSQL.
///
/// A plain PostgreSQL transaction does not prevent two writers from reading
/// the same upload state and then updating or deleting it from a stale read.
/// A transaction advisory lock makes later writers wait until the first
/// commits. The lock key uses a separate namespace from [`lock_bucket`] and
/// [`lock_object_key`]. Callers take [`lock_bucket`] first, then this lock,
/// then any object key lock. SQLite already holds a database-wide write lock,
/// so this function does nothing there.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) async fn lock_multipart_upload(
    txn: &DatabaseTransaction,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<(), DbErr> {
    #[cfg(feature = "postgres")]
    if txn.get_database_backend() == DbBackend::Postgres {
        let upload = format!("multipart:{bucket}/{key}/{upload_id}");
        txn.execute_raw(sea_orm::Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            [upload.into()],
        ))
        .await?;

        return Ok(());
    }

    let _ = (txn, bucket, key, upload_id);
    Ok(())
}

/// The process-level metadata store handle.
///
/// The S3 repository and the Telegram session store share one handle. A redb
/// file, a SQLite file, and a PostgreSQL database are separate stores. The
/// code does not move data from one backend to the other.
#[derive(Clone, Debug)]
pub enum MetadataStore {
    /// A redb database file.
    Redb(Store),
    /// A `SeaORM` connection to a SQLite or PostgreSQL database.
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    Sql(Arc<DatabaseConnection>),
}

impl MetadataStore {
    /// Open the metadata store for `backend` at `url`.
    ///
    /// A redb or SQLite value is a filesystem path. The code creates the file
    /// when it does not exist. A PostgreSQL value is a connection URL.
    ///
    /// # Errors
    ///
    /// Returns an error when the build omits the backend, when `url` is
    /// invalid, or when the store cannot open the database.
    pub async fn open(backend: DatabaseBackend, url: impl AsRef<str>) -> Result<Self, StoreError> {
        let url = url.as_ref();
        match backend {
            DatabaseBackend::Redb => Ok(Self::Redb(Store::open(url)?)),
            DatabaseBackend::Sqlite | DatabaseBackend::Postgres => {
                Self::open_sql(backend, url).await
            }
        }
    }

    /// Open an isolated in-memory redb database. Every call returns its own
    /// database.
    ///
    /// # Errors
    ///
    /// Returns an error when redb cannot create the database or its tables.
    pub fn in_memory() -> Result<Self, StoreError> {
        Ok(Self::Redb(Store::in_memory()?))
    }

    /// Open an isolated in-memory SQLite database. Test support only.
    #[cfg(all(test, feature = "sqlite"))]
    pub(crate) async fn in_memory_sqlite() -> anyhow::Result<Self> {
        let name = uuid::Uuid::new_v4();
        let url = format!("sqlite:file:memdb-{name}?mode=memory&cache=shared");
        let db = SeaOrmDatabase::connect(sqlite_connect_options(url)).await?;

        Ok(Self::Sql(Arc::new(db)))
    }

    /// Open a SQL backend at `url`.
    async fn open_sql(backend: DatabaseBackend, url: &str) -> Result<Self, StoreError> {
        match backend {
            DatabaseBackend::Sqlite => Self::open_sqlite(url).await,
            DatabaseBackend::Postgres => Self::open_postgres(url).await,
            DatabaseBackend::Redb => Err(StoreError::NotSql),
        }
    }

    #[cfg(feature = "sqlite")]
    async fn open_sqlite(path: &str) -> Result<Self, StoreError> {
        let options = if path == ":memory:" {
            sqlite_connect_options("sqlite::memory:".to_string())
        } else {
            sqlite_path_connect_options(path)
        };
        let db =
            SeaOrmDatabase::connect(options)
                .await
                .map_err(|source| StoreError::OpenSqlite {
                    path: path.to_string(),
                    source,
                })?;

        Ok(Self::Sql(Arc::new(db)))
    }

    #[cfg(not(feature = "sqlite"))]
    async fn open_sqlite(_path: &str) -> Result<Self, StoreError> {
        Err(StoreError::BackendUnavailable { backend: "sqlite" })
    }

    #[cfg(feature = "postgres")]
    async fn open_postgres(url: &str) -> Result<Self, StoreError> {
        // Do not put the URL in the error: it can hold a password.
        let db = SeaOrmDatabase::connect(sql_connect_options(url.to_string()))
            .await
            .map_err(|source| StoreError::OpenPostgres { source })?;

        Ok(Self::Sql(Arc::new(db)))
    }

    #[cfg(not(feature = "postgres"))]
    async fn open_postgres(_url: &str) -> Result<Self, StoreError> {
        Err(StoreError::BackendUnavailable {
            backend: "postgres",
        })
    }
}

/// The shared redb store.
///
/// The type is cheap to clone. Every clone refers to the same database file.
#[derive(Clone, Debug)]
pub struct Store {
    db: Arc<Database>,
    #[cfg(test)]
    faults: Arc<Faults>,
}

impl Store {
    /// Open a redb database file. The code creates the file when it does not
    /// exist.
    ///
    /// A SQLite file at the same path is a different store. The redb backend
    /// does not open or import it.
    ///
    /// # Errors
    ///
    /// Returns an error when redb cannot create the file at `path` or cannot
    /// create the tables.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let db = Database::create(path).map_err(|source| StoreError::OpenRedb {
            path: path.display().to_string(),
            source,
        })?;
        let store = Self {
            db: Arc::new(db),
            #[cfg(test)]
            faults: Arc::default(),
        };

        store.init_tables()?;

        Ok(store)
    }

    /// Open an isolated in-memory database. Every call returns its own
    /// database.
    ///
    /// # Errors
    ///
    /// Returns an error when redb cannot create the database or its tables.
    pub fn in_memory() -> Result<Self, StoreError> {
        let backend = redb::backends::InMemoryBackend::new();
        let db = Database::builder().create_with_backend(backend)?;
        let store = Self {
            db: Arc::new(db),
            #[cfg(test)]
            faults: Arc::default(),
        };

        store.init_tables()?;

        Ok(store)
    }

    fn init_tables(&self) -> Result<(), StoreError> {
        let txn = self.db.begin_write()?;
        {
            txn.open_table(BUCKETS)?;
            txn.open_table(OBJECTS)?;
            txn.open_table(LATEST)?;
            txn.open_table(VERSIONS)?;
            txn.open_table(MULTIPART)?;
            txn.open_table(BLOBS)?;
            txn.open_table(PUBLISH_INTENTS)?;
            txn.open_table(PUBLISH_INTENT_DUE)?;
            txn.open_table(DC_HOME)?;
            txn.open_table(DC_OPTIONS)?;
            txn.open_table(PEER_INFO)?;
            txn.open_table(UPDATE_STATE)?;
            txn.open_table(CHANNEL_STATE)?;
        }
        {
            let objects = txn.open_table(OBJECTS)?;
            let mut versions = txn.open_table(VERSIONS)?;
            versions.retain(|_, _| false)?;
            for entry in objects.iter()? {
                let (_, value) = entry?;
                let row: ObjectRow = decode(value.value())?;
                versions.insert(version_key(&row), &())?;
            }
        }
        txn.commit()?;

        Ok(())
    }

    /// Run `f` on the blocking thread pool.
    ///
    /// The function takes owned inputs and returns owned output. The redb
    /// database handle is cloned into the task. No transaction crosses an
    /// `.await`.
    pub(crate) async fn run<T, E, F>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce(&Database) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: From<StoreError> + Send + 'static,
    {
        let db = Arc::clone(&self.db);
        match tokio::task::spawn_blocking(move || f(&db)).await {
            Ok(result) => result,
            Err(err) => Err(E::from(StoreError::Join(err))),
        }
    }

    /// Start a read transaction.
    pub(crate) fn read(&self) -> Result<redb::ReadTransaction, StoreError> {
        Ok(self.db.begin_read()?)
    }

    /// Start a write transaction. Test support only.
    #[cfg(test)]
    pub(crate) fn write(&self) -> Result<redb::WriteTransaction, StoreError> {
        Ok(self.db.begin_write()?)
    }

    /// Whether a test fault is active. Always false in production.
    pub(crate) fn fault(&self, fault: Fault) -> bool {
        #[cfg(test)]
        {
            self.faults.flags[fault as usize].load(Ordering::SeqCst)
        }
        #[cfg(not(test))]
        {
            let _ = fault;
            false
        }
    }

    /// Whether a test asked the next insert of `id` to fail. Always false in
    /// production.
    pub(crate) fn fail_blob_insert(&self, id: &str) -> bool {
        #[cfg(test)]
        {
            self.faults
                .fail_blob_insert
                .lock()
                .is_ok_and(|value| value.as_deref() == Some(id))
        }
        #[cfg(not(test))]
        {
            let _ = id;
            false
        }
    }
}

/// Encode a row as JSON bytes.
pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, StoreError> {
    Ok(serde_json::to_vec(value)?)
}

/// Decode a row from JSON bytes.
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, StoreError> {
    Ok(serde_json::from_slice(bytes)?)
}

/// Key of one row in the version index.
pub(crate) fn version_key(row: &ObjectRow) -> (&str, &str, u64, &str) {
    (
        &row.bucket_id,
        &row.id,
        inverted_timestamp(row.last_modified),
        &row.version_id,
    )
}

/// Invert a timestamp so an ascending scan returns newest rows first.
///
/// A signed nanosecond count maps into an increasing unsigned value through
/// the sign-bit bias. Timestamps outside the nanosecond range clamp to the
/// nearest ordering endpoint: before the range maps to the low endpoint and
/// after the range maps to the high endpoint. The endpoints stay distinct.
pub(crate) fn inverted_timestamp(timestamp: DateTime<Utc>) -> u64 {
    let encoded = match timestamp.timestamp_nanos_opt() {
        Some(nanos) => (nanos as u64) ^ (1_u64 << 63),
        None if timestamp.timestamp() < 0 => 0,
        None => u64::MAX,
    };
    u64::MAX - encoded
}

#[cfg(test)]
mod test_support {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

    use redb::ReadableTable;

    use super::*;

    impl Store {
        /// Set or clear a fault.
        pub(crate) fn set_fault(&self, fault: Fault, on: bool) {
            self.faults.flags[fault as usize].store(on, Ordering::SeqCst);
        }

        /// Fail the next insert of `id`.
        pub(crate) fn fail_blob_insert_for(&self, id: &str) {
            *self.faults.fail_blob_insert.lock().expect("fault lock") = Some(id.to_owned());
        }

        /// Insert an object row and keep both indexes in step.
        pub(crate) fn seed_object(&self, row: &ObjectRow) {
            let txn = self.write().expect("write");
            {
                let mut objects = txn.open_table(OBJECTS).expect("objects");
                let mut versions = txn.open_table(VERSIONS).expect("versions");
                let mut latest = txn.open_table(LATEST).expect("latest");
                let bytes = encode(row).expect("encode object");
                objects
                    .insert(
                        (
                            row.bucket_id.as_str(),
                            row.id.as_str(),
                            row.version_id.as_str(),
                        ),
                        bytes.as_slice(),
                    )
                    .expect("insert object");
                versions
                    .insert(version_key(row), &())
                    .expect("insert version");
                if row.is_latest {
                    latest
                        .insert(
                            (row.bucket_id.as_str(), row.id.as_str()),
                            row.version_id.as_str(),
                        )
                        .expect("insert latest");
                }
            }
            txn.commit().expect("commit");
        }

        /// Insert a blob row.
        pub(crate) fn seed_blob(&self, row: &BlobRow) {
            let txn = self.write().expect("write");
            {
                let mut table = txn.open_table(BLOBS).expect("blobs");
                let bytes = encode(row).expect("encode blob");
                table
                    .insert(row.id.as_str(), bytes.as_slice())
                    .expect("insert");
            }
            txn.commit().expect("commit");
        }

        /// Replace one blob reference count.
        pub(crate) fn set_blob_refs(&self, id: &str, refs: i64) {
            let txn = self.write().expect("write");
            {
                let mut table = txn.open_table(BLOBS).expect("blobs");
                let current = table
                    .get(id)
                    .expect("get blob")
                    .expect("blob row")
                    .value()
                    .to_vec();
                let mut row: BlobRow = decode(&current).expect("decode blob");
                row.refs = refs;
                let bytes = encode(&row).expect("encode blob");
                table.insert(id, bytes.as_slice()).expect("insert");
            }
            txn.commit().expect("commit");
        }

        /// All blob rows, ordered by id.
        pub(crate) fn all_blobs(&self) -> Vec<BlobRow> {
            let txn = self.read().expect("read");
            let table = txn.open_table(BLOBS).expect("blobs");
            table
                .iter()
                .expect("iterate")
                .map(|entry| {
                    let (_, value) = entry.expect("entry");
                    decode(value.value()).expect("decode blob")
                })
                .collect()
        }

        /// All object rows for one bucket.
        pub(crate) fn all_objects(&self, bucket: &str) -> Vec<ObjectRow> {
            let txn = self.read().expect("read");
            let table = txn.open_table(OBJECTS).expect("objects");
            table
                .range((bucket, "", "")..)
                .expect("range")
                .take_while(|entry| entry.as_ref().is_ok_and(|(key, _)| key.value().0 == bucket))
                .map(|entry| {
                    let (_, value) = entry.expect("entry");
                    decode(value.value()).expect("decode object")
                })
                .collect()
        }

        /// All publish intent rows.
        pub(crate) fn all_publish_intents(&self) -> Vec<PublishIntentRow> {
            let txn = self.read().expect("read");
            let table = txn.open_table(PUBLISH_INTENTS).expect("intents");
            table
                .iter()
                .expect("iterate")
                .map(|entry| {
                    let (_, value) = entry.expect("entry");
                    decode(value.value()).expect("decode intent")
                })
                .collect()
        }

        /// Insert a publish intent row and its due index entry when pending.
        pub(crate) fn seed_publish_intent(&self, row: &PublishIntentRow) {
            let txn = self.write().expect("write");
            {
                let mut table = txn.open_table(PUBLISH_INTENTS).expect("intents");
                let mut due = txn.open_table(PUBLISH_INTENT_DUE).expect("due");
                let bytes = encode(row).expect("encode intent");
                table
                    .insert(row.publish_id.as_str(), bytes.as_slice())
                    .expect("insert");
                if row.resolved_at.is_none() {
                    due.insert(
                        (
                            publish_intent_scheduled_at(row).timestamp_millis(),
                            row.publish_id.as_str(),
                        ),
                        &(),
                    )
                    .expect("insert due");
                }
            }
            txn.commit().expect("commit");
        }

        /// Replace the creation time of a pending intent.
        pub(crate) fn set_publish_intent_created_at(
            &self,
            publish_id: &str,
            created_at: DateTime<Utc>,
        ) {
            let txn = self.write().expect("write");
            {
                let mut table = txn.open_table(PUBLISH_INTENTS).expect("intents");
                let mut due = txn.open_table(PUBLISH_INTENT_DUE).expect("due");
                let current = table
                    .get(publish_id)
                    .expect("get intent")
                    .expect("intent row")
                    .value()
                    .to_vec();
                let mut row: PublishIntentRow = decode(&current).expect("decode intent");
                let old = publish_intent_scheduled_at(&row);
                row.created_at = created_at;
                let bytes = encode(&row).expect("encode intent");
                table.insert(publish_id, bytes.as_slice()).expect("insert");
                if row.resolved_at.is_none() {
                    due.remove((old.timestamp_millis(), publish_id))
                        .expect("remove old due");
                    due.insert(
                        (
                            publish_intent_scheduled_at(&row).timestamp_millis(),
                            publish_id,
                        ),
                        &(),
                    )
                    .expect("insert due");
                }
            }
            txn.commit().expect("commit");
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

    use redb::ReadableTable;

    use super::*;

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_paths_with_url_metacharacters_open_the_exact_file() {
        use sea_orm::ConnectionTrait;

        let root = std::env::temp_dir().join(format!("tele-s3-sqlite-{}", uuid::Uuid::new_v4()));
        let dir = root.join("space ?#% dir");
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("store ?#%.sqlite");
        let path_text = path.to_str().expect("the temporary path is UTF-8");

        {
            let store = MetadataStore::open(DatabaseBackend::Sqlite, path_text)
                .await
                .expect("open SQLite path with metacharacters");
            let MetadataStore::Sql(db) = &store else {
                panic!("sqlite must return a SQL store");
            };
            db.execute_unprepared("CREATE TABLE smoke (id INTEGER)")
                .await
                .expect("create smoke table");
        }
        assert!(path.exists(), "the exact path must exist");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn backend_names_parse() {
        assert_eq!(DatabaseBackend::parse("redb"), Some(DatabaseBackend::Redb));
        assert_eq!(
            DatabaseBackend::parse(" SQLITE "),
            Some(DatabaseBackend::Sqlite)
        );
        assert_eq!(
            DatabaseBackend::parse("PostgreSQL"),
            Some(DatabaseBackend::Postgres)
        );
        assert_eq!(DatabaseBackend::parse("mongo"), None);
    }

    #[test]
    fn backend_names_render() {
        assert_eq!(DatabaseBackend::Redb.as_str(), "redb");
        assert_eq!(DatabaseBackend::Sqlite.as_str(), "sqlite");
        assert_eq!(DatabaseBackend::Postgres.as_str(), "postgres");
    }

    #[cfg(not(feature = "sqlite"))]
    #[tokio::test]
    async fn the_sqlite_backend_names_the_missing_feature() {
        let error = MetadataStore::open(DatabaseBackend::Sqlite, "unused.sqlite")
            .await
            .expect_err("the build has no SQLite feature");

        let message = error.to_string();
        assert!(message.contains("sqlite"), "{message}");
        assert!(message.contains("feature"), "{message}");
    }

    #[cfg(not(feature = "postgres"))]
    #[tokio::test]
    async fn the_postgres_backend_names_the_missing_feature() {
        let error = MetadataStore::open(DatabaseBackend::Postgres, "postgres://localhost/tele_s3")
            .await
            .expect_err("the build has no PostgreSQL feature");

        let message = error.to_string();
        assert!(message.contains("postgres"), "{message}");
        assert!(message.contains("feature"), "{message}");
    }

    fn timestamp(raw: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(raw)
            .expect("timestamp")
            .with_timezone(&Utc)
    }

    #[test]
    fn inverted_timestamp_orders_extreme_and_same_millisecond_values() {
        let ancient = timestamp("1000-01-01T00:00:00Z");
        let before_epoch = timestamp("1969-12-31T23:59:59.999999Z");
        let epoch = timestamp("1970-01-01T00:00:00Z");
        let early = timestamp("2024-01-01T00:00:00.000100Z");
        let late = timestamp("2024-01-01T00:00:00.000200Z");
        let far_future = timestamp("9999-12-31T23:59:59Z");

        assert_eq!(inverted_timestamp(ancient), u64::MAX);
        assert_eq!(inverted_timestamp(far_future), 0);
        assert_ne!(inverted_timestamp(ancient), inverted_timestamp(far_future));
        assert!(inverted_timestamp(ancient) > inverted_timestamp(before_epoch));
        assert!(inverted_timestamp(before_epoch) > inverted_timestamp(epoch));
        assert!(inverted_timestamp(epoch) > inverted_timestamp(late));
        assert!(inverted_timestamp(early) > inverted_timestamp(late));
        assert!(inverted_timestamp(early) > inverted_timestamp(far_future));
        assert_ne!(inverted_timestamp(early), inverted_timestamp(late));
    }

    #[test]
    fn opening_rebuilds_the_version_index_with_full_timestamp_keys() {
        let path =
            std::env::temp_dir().join(format!("tele-s3-versions-{}.redb", uuid::Uuid::new_v4()));
        let row = ObjectRow {
            bucket_id: "b".into(),
            id: "k".into(),
            version_id: "v1".into(),
            is_latest: true,
            is_delete_marker: false,
            size: 1,
            last_modified: timestamp("2024-01-01T00:00:00.000200Z"),
            content_type: None,
            etag: None,
            user_metadata: serde_json::json!({}),
            tags: serde_json::json!([]),
            checksums: serde_json::json!({}),
            content: serde_json::json!({"item": []}),
        };
        {
            let store = Store::open(&path).expect("create store");
            let txn = store.write().expect("write");
            {
                let mut objects = txn.open_table(OBJECTS).expect("objects");
                let bytes = encode(&row).expect("encode row");
                objects
                    .insert(
                        (
                            row.bucket_id.as_str(),
                            row.id.as_str(),
                            row.version_id.as_str(),
                        ),
                        bytes.as_slice(),
                    )
                    .expect("insert row");
            }
            {
                let mut versions = txn.open_table(VERSIONS).expect("versions");
                let old_millis = u64::try_from(row.last_modified.timestamp_millis()).expect("ms");
                versions
                    .insert(
                        (
                            row.bucket_id.as_str(),
                            row.id.as_str(),
                            u64::MAX - old_millis,
                            row.version_id.as_str(),
                        ),
                        &(),
                    )
                    .expect("insert old key");
            }
            txn.commit().expect("commit");
        }

        let store = Store::open(&path).expect("reopen store");
        {
            let txn = store.read().expect("read");
            let versions = txn.open_table(VERSIONS).expect("versions");
            let keys: Vec<(String, String, u64, String)> = versions
                .iter()
                .expect("iterate versions")
                .map(|entry| {
                    let (key, _) = entry.expect("entry");
                    let (bucket, object_id, inverted, version_id) = key.value();
                    (
                        bucket.to_string(),
                        object_id.to_string(),
                        inverted,
                        version_id.to_string(),
                    )
                })
                .collect();
            assert_eq!(
                keys,
                [(
                    "b".to_string(),
                    "k".to_string(),
                    inverted_timestamp(row.last_modified),
                    "v1".to_string(),
                )]
            );
        }
        drop(store);
        let _ = std::fs::remove_file(path);
    }
}
