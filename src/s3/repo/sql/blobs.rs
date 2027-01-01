use std::collections::HashSet;

use s3s::{S3Error, S3Result};
use sea_orm::prelude::Expr;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, ExprTrait, QueryFilter, QueryOrder,
    QuerySelect, QueryTrait, Set,
};
use tracing::instrument;

use super::Repository;
use super::entity;

/// Reference count that marks a row for backend deletion.
///
/// The value stays below any count an old underflow can produce. A row left
/// negative by an old bug still reads as released. It does not read as claimed.
const BLOB_REF_DELETING: i64 = i64::MIN;

impl Repository {
    /// Insert a blob row owned by one reference.
    ///
    /// This function takes any connection. The row can be written on its own
    /// (`&self.db`). The row can also be written inside a caller's transaction.
    pub(super) async fn insert_blob<C: ConnectionTrait>(
        conn: &C,
        id: String,
        size: u64,
    ) -> S3Result<()> {
        let existing = entity::blob::Entity::find_by_id(id.clone())
            .one(conn)
            .await
            .map_err(S3Error::internal_error)?;
        if existing.is_some() {
            return Err(S3Error::internal_error(std::io::Error::other(
                "blob row already exists",
            )));
        }

        let active_model = entity::blob::ActiveModel {
            id: Set(id),
            size: Set(i64::from(Self::checked_size(size)?)),
            refs: Set(1),
            created_at: Set(chrono::Local::now().to_utc()),
        };

        entity::blob::Entity::insert(active_model)
            .exec(conn)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(())
    }

    /// Register a new backend blob with one reference.
    #[allow(dead_code)]
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn register_new_blob(&self, id: String, size: u64) -> S3Result<()> {
        Self::insert_blob(&self.db, id, size).await
    }

    /// Record the intent to publish an object before the backend runs.
    ///
    /// The write uses the caller's own identifier (`publish_id`). An object
    /// published without an answer can still be found by that identifier.
    ///
    /// The code inserts the row up front. A failure leaves the intent on
    /// record. That includes a failure with no answer. A caller that cannot
    /// record the intent must not call the backend. An unrecorded publish is
    /// unrecoverable.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn record_publish_intent(
        &self,
        publish_id: String,
        bucket_id: String,
        object_id: String,
        size: u64,
    ) -> S3Result<()> {
        let existing = entity::publish_intent::Entity::find_by_id(publish_id.clone())
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?;
        if existing.is_some() {
            return Err(S3Error::internal_error(std::io::Error::other(
                "publish intent already exists",
            )));
        }

        let active_model = entity::publish_intent::ActiveModel {
            publish_id: Set(publish_id),
            bucket_id: Set(bucket_id),
            object_id: Set(object_id),
            size: Set(i64::from(Self::checked_size(size)?)),
            blob_id: Set(None),
            created_at: Set(chrono::Local::now().to_utc()),
            last_attempt_at: Set(None),
            resolved_at: Set(None),
        };

        entity::publish_intent::Entity::insert(active_model)
            .exec(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(())
    }

    /// Mark a recorded intent resolved after the backend returns a key.
    ///
    /// Test-only: every production success path resolves inside the publish
    /// transaction.
    #[cfg(test)]
    pub(crate) async fn resolve_publish_intent(
        &self,
        publish_id: &str,
        blob_id: String,
    ) -> S3Result<()> {
        Self::resolve_publish_intent_txn(&self.db, publish_id, blob_id).await
    }

    /// Mark an intent resolved on any connection.
    ///
    /// A missing or already-resolved row is an error. The write has produced a
    /// backend blob. Continuing would create an unrecorded publish.
    #[instrument(skip(conn), level = "debug", err)]
    pub(super) async fn resolve_publish_intent_txn<C: ConnectionTrait>(
        conn: &C,
        publish_id: &str,
        blob_id: String,
    ) -> S3Result<()> {
        let now = chrono::Local::now().to_utc();

        let result = entity::publish_intent::Entity::update_many()
            .col_expr(
                entity::publish_intent::Column::BlobId,
                sea_orm::sea_query::Expr::value(blob_id),
            )
            .col_expr(
                entity::publish_intent::Column::ResolvedAt,
                sea_orm::sea_query::Expr::value(now),
            )
            .filter(entity::publish_intent::Column::PublishId.eq(publish_id))
            .filter(entity::publish_intent::Column::ResolvedAt.is_null())
            .exec(conn)
            .await
            .map_err(S3Error::internal_error)?;

        if result.rows_affected != 1 {
            return Err(S3Error::internal_error(std::io::Error::other(
                "publish intent was not pending",
            )));
        }

        Ok(())
    }

    /// Pending publish intents older than `older_than`. Oldest first. Capped
    /// at `limit` rows.
    pub(crate) async fn pending_publish_intents(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u64,
    ) -> S3Result<Vec<crate::storage::PublishIntentRow>> {
        let models = entity::publish_intent::Entity::find()
            .filter(entity::publish_intent::Column::ResolvedAt.is_null())
            .filter(entity::publish_intent::Column::CreatedAt.lt(older_than))
            .order_by_with_nulls(
                entity::publish_intent::Column::LastAttemptAt,
                sea_orm::sea_query::Order::Asc,
                sea_orm::sea_query::NullOrdering::First,
            )
            .order_by_asc(entity::publish_intent::Column::CreatedAt)
            .order_by_asc(entity::publish_intent::Column::PublishId)
            .limit(limit)
            .all(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        models.into_iter().map(TryInto::try_into).collect()
    }

    /// Record a reconciliation attempt for the listed pending intents.
    pub(crate) async fn mark_publish_intents_attempted(
        &self,
        publish_ids: &[String],
        attempted_at: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<()> {
        if publish_ids.is_empty() {
            return Ok(());
        }

        entity::publish_intent::Entity::update_many()
            .col_expr(
                entity::publish_intent::Column::LastAttemptAt,
                Expr::value(attempted_at),
            )
            .filter(entity::publish_intent::Column::ResolvedAt.is_null())
            .filter(entity::publish_intent::Column::PublishId.is_in(publish_ids.to_vec()))
            .exec(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(())
    }

    /// Drop the recorded intents whose publishes are settled.
    ///
    /// The statement is guarded on `resolved_at IS NULL`. A write that resolves
    /// between selection and this statement keeps its row.
    pub(crate) async fn clear_publish_intents(&self, publish_ids: &[String]) -> S3Result<()> {
        if publish_ids.is_empty() {
            return Ok(());
        }

        entity::publish_intent::Entity::delete_many()
            .filter(entity::publish_intent::Column::PublishId.is_in(publish_ids.to_vec()))
            .filter(entity::publish_intent::Column::ResolvedAt.is_null())
            .exec(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(())
    }

    /// Acquire one more reference for each listed blob.
    ///
    /// Every id must already exist and be acquirable. All increments commit
    /// together. If any id is missing or claimed for deletion, the transaction
    /// rolls back. The call fails. No reference is acquired.
    #[instrument(skip(self, items), level = "debug", err)]
    pub(crate) async fn acquire_blob_refs(&self, items: &[(String, u64)]) -> S3Result<()> {
        use sea_orm::{DbBackend, Statement};

        if items.is_empty() {
            return Ok(());
        }

        let backend = self.db.get_database_backend();
        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<()> = async {
            for (id, _) in items {
                let values = [sea_orm::Value::from(id.clone())];
                let sql = match backend {
                    DbBackend::MySql => {
                        "UPDATE `s3_blob` SET `refs` = `refs` + 1 WHERE `id` = ?".to_string()
                    }
                    DbBackend::Postgres => {
                        "UPDATE \"s3_blob\" SET \"refs\" = \"refs\" + 1 WHERE \"id\" = $1"
                            .to_string()
                    }
                    _ => "UPDATE \"s3_blob\" SET \"refs\" = \"refs\" + 1 WHERE \"id\" = ?"
                        .to_string(),
                };

                txn.execute_raw(Statement::from_sql_and_values(backend, sql, values))
                    .await
                    .map_err(S3Error::internal_error)?;

                let after = entity::blob::Entity::find_by_id(id.clone())
                    .one(&txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                match after {
                    Some(model) if model.refs > 0 => {}
                    Some(_) => {
                        return Err(S3Error::internal_error(std::io::Error::other(format!(
                            "blob {id} is claimed for deletion; the acquire was rolled back"
                        ))));
                    }
                    None => {
                        return Err(S3Error::internal_error(std::io::Error::other(format!(
                            "blob {id} is missing and cannot be acquired"
                        ))));
                    }
                }
            }

            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(())
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Drop one reference for each listed blob id. Return the ids whose count
    /// reached zero.
    ///
    /// The rows of returned ids are kept. The caller must try the backend
    /// delete first. Then the caller must call
    /// [`Self::delete_released_blob_rows`] for removed ids.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn release_blob_refs(&self, ids: &[String]) -> S3Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;
        let result = Self::release_blob_refs_on(&txn, ids).await;

        match result {
            Ok(released) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(released)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Drop one reference for each listed blob id on `conn`. Return the ids
    /// whose count reached zero.
    pub(super) async fn release_blob_refs_on<C: ConnectionTrait>(
        conn: &C,
        ids: &[String],
    ) -> S3Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        // The same blob may back several slices of one object (e.g.
        // repeated UploadPartCopy ranges). Each slice holds its own
        // reference, so count occurrences instead of decrementing once.
        let mut counts: std::collections::HashMap<&str, i64> = std::collections::HashMap::new();
        for id in ids {
            *counts.entry(id.as_str()).or_default() += 1;
        }

        let mut distinct: Vec<&str> = counts.keys().copied().collect();
        distinct.sort_unstable();

        let mut released: Vec<String> = Vec::new();

        for id in distinct {
            let n = counts[id];

            // One statement subtracts and clamps. A row that is already
            // zero or negative is left alone, so a repeated release can
            // never drive the count down again.
            let updated = entity::blob::Entity::update_many()
                .col_expr(
                    entity::blob::Column::Refs,
                    Expr::case(
                        Expr::col(entity::blob::Column::Refs).lte(n),
                        Expr::value(0i64),
                    )
                    .finally(Expr::col(entity::blob::Column::Refs).sub(n))
                    .into(),
                )
                .filter(entity::blob::Column::Id.eq(id))
                .filter(entity::blob::Column::Refs.gt(0))
                .exec(conn)
                .await
                .map_err(S3Error::internal_error)?;

            if updated.rows_affected == 0 {
                // Absent, already released, or claimed for deletion.
                continue;
            }

            // The update holds the row until the caller commits, so this
            // read sees the value this call produced and no later writer.
            let after = entity::blob::Entity::find_by_id(id.to_string())
                .one(conn)
                .await
                .map_err(S3Error::internal_error)?;

            if after.is_none_or(|model| model.refs <= 0) {
                released.push(id.to_string());
            }
        }

        released.sort_unstable();
        Ok(released)
    }

    /// Claim released rows for backend deletion.
    ///
    /// The claim moves `refs` to [`BLOB_REF_DELETING`]. Only one caller can
    /// own the delete. An acquirer that meets the sentinel fails.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn claim_released_blob_rows(&self, ids: &[String]) -> S3Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<Vec<String>> = async {
            let mut distinct: Vec<&str> = ids.iter().map(String::as_str).collect();
            distinct.sort_unstable();
            distinct.dedup();

            let mut claimed: Vec<String> = Vec::new();

            for id in distinct {
                let updated = entity::blob::Entity::update_many()
                    .col_expr(entity::blob::Column::Refs, Expr::value(BLOB_REF_DELETING))
                    .filter(entity::blob::Column::Id.eq(id))
                    .filter(entity::blob::Column::Refs.lte(0))
                    .filter(entity::blob::Column::Refs.ne(BLOB_REF_DELETING))
                    .exec(&txn)
                    .await
                    .map_err(S3Error::internal_error)?;

                if updated.rows_affected > 0 {
                    claimed.push(id.to_string());
                }
            }

            claimed.sort_unstable();
            Ok(claimed)
        }
        .await;

        match result {
            Ok(claimed) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(claimed)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Put claimed rows back into the released state.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn restore_released_blob_rows(&self, ids: &[String]) -> S3Result<()> {
        if ids.is_empty() {
            return Ok(());
        }

        for chunk in ids.chunks(Self::BLOB_DELETE_CHUNK) {
            entity::blob::Entity::update_many()
                .col_expr(entity::blob::Column::Refs, Expr::value(0i64))
                .filter(entity::blob::Column::Id.is_in(chunk.to_vec()))
                .filter(entity::blob::Column::Refs.eq(BLOB_REF_DELETING))
                .exec(&self.db)
                .await
                .map_err(S3Error::internal_error)?;
        }

        Ok(())
    }

    /// Current reference count for a blob id. Returns 0 if the row is absent.
    #[allow(dead_code)]
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn blob_ref_count(&self, id: &str) -> S3Result<i64> {
        let model = entity::blob::Entity::find_by_id(id.to_string())
            .one(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        Ok(model.map_or(0, |m| m.refs))
    }

    /// Reference counts for several blob ids in one query.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn blob_ref_counts(
        &self,
        ids: &[String],
    ) -> S3Result<std::collections::HashMap<String, i64>> {
        if ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }

        let models = entity::blob::Entity::find()
            .filter(entity::blob::Column::Id.is_in(ids.to_vec()))
            .all(&self.db)
            .await
            .map_err(S3Error::internal_error)?;
        let mut counts = std::collections::HashMap::new();
        for model in models {
            counts.insert(model.id, model.refs);
        }
        for id in ids {
            counts.entry(id.clone()).or_insert(0);
        }

        Ok(counts)
    }

    /// Delete blob rows whose backend data the caller removed.
    ///
    /// The statement is guarded on `refs <= 0`. A reference acquired between
    /// the decision and this statement cannot take the row from a live holder.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn delete_released_blob_rows(&self, ids: &[String]) -> S3Result<()> {
        if ids.is_empty() {
            return Ok(());
        }

        for chunk in ids.chunks(Self::BLOB_DELETE_CHUNK) {
            entity::blob::Entity::delete_many()
                .filter(entity::blob::Column::Id.is_in(chunk.to_vec()))
                .filter(entity::blob::Column::Refs.lte(0))
                .exec(&self.db)
                .await
                .map_err(S3Error::internal_error)?;
        }

        Ok(())
    }

    /// Reconciliation caps. They keep a start-up pass bounded.
    const BLOB_SCAN_BATCH: u64 = 512;
    const BLOB_DELETE_CHUNK: usize = 256;
    const BLOB_MAX_CANDIDATES: u64 = 250_000;

    /// Return sorted ids of unreferenced blob rows with zero references or an
    /// age past `older_than`.
    ///
    /// A row qualifies when no object version and no in-progress multipart
    /// upload references it. A released row can retry at any age. This method
    /// does not delete rows. The second element is true when more candidates
    /// remain after the cap.
    #[cfg(test)]
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn orphan_blob_ids(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<(Vec<String>, bool)> {
        self.orphan_blob_ids_with_cap(older_than, Self::BLOB_MAX_CANDIDATES as usize)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn orphan_blob_ids_with_cap(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        cap: usize,
    ) -> S3Result<(Vec<String>, bool)> {
        let (snapshots, remaining) = self.orphan_blob_snapshots_with_cap(older_than, cap).await?;

        Ok((snapshots.into_iter().map(|(id, _)| id).collect(), remaining))
    }

    /// Return orphan ids with the reference count seen during the scan.
    #[cfg(test)]
    pub(crate) async fn orphan_blob_snapshots(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<(Vec<(String, i64)>, bool)> {
        self.orphan_blob_snapshots_with_cap(older_than, Self::BLOB_MAX_CANDIDATES as usize)
            .await
    }

    async fn orphan_blob_snapshots_with_cap(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        cap: usize,
    ) -> S3Result<(Vec<(String, i64)>, bool)> {
        let mut orphans: Vec<(String, i64)> = Vec::new();
        let mut remaining = false;
        let mut cursor: Option<String> = None;

        loop {
            let page = entity::blob::Entity::find()
                .select_only()
                .column(entity::blob::Column::Id)
                .column(entity::blob::Column::Refs)
                .filter(
                    Condition::any()
                        .add(entity::blob::Column::CreatedAt.lt(older_than))
                        .add(entity::blob::Column::Refs.lte(0)),
                )
                .apply_if(cursor.as_ref(), |query, c| {
                    query.filter(entity::blob::Column::Id.gt(c))
                })
                .order_by_asc(entity::blob::Column::Id)
                .limit(Self::BLOB_SCAN_BATCH)
                .into_tuple::<(String, i64)>()
                .all(&self.db)
                .await
                .map_err(S3Error::internal_error)?;

            let page_len = page.len();
            let last = match page.last() {
                Some((last, _)) => last.clone(),
                None => break,
            };
            cursor = Some(last);

            let candidate_ids: HashSet<String> = page.iter().map(|(id, _)| id.clone()).collect();
            let mut referenced: HashSet<&str> = HashSet::new();
            self.stream_object_blob_ids(&candidate_ids, &mut referenced)
                .await?;
            self.stream_multipart_blob_ids(&candidate_ids, &mut referenced)
                .await?;

            for (id, refs) in page {
                if referenced.contains(id.as_str()) {
                    continue;
                }
                if orphans.len() >= cap {
                    remaining = true;
                    break;
                }
                orphans.push((id, refs));
            }

            if remaining || (page_len as u64) < Self::BLOB_SCAN_BATCH {
                break;
            }
        }

        Ok((orphans, remaining))
    }

    /// Claim orphan rows under the age and reference rules.
    ///
    /// The claim marks each selected row for deletion before any backend
    /// delete. The second element is true when more candidates remain after
    /// the cap.
    #[instrument(skip(self), level = "debug", err)]
    pub(crate) async fn claim_orphan_blob_rows(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        recover_stale: bool,
    ) -> S3Result<(Vec<String>, bool)> {
        self.claim_orphan_blob_rows_with_cap(
            older_than,
            recover_stale,
            Self::BLOB_MAX_CANDIDATES as usize,
        )
        .await
    }

    pub(crate) async fn claim_orphan_blob_rows_with_cap(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        recover_stale: bool,
        cap: usize,
    ) -> S3Result<(Vec<String>, bool)> {
        let (snapshots, remaining) = self.orphan_blob_snapshots_with_cap(older_than, cap).await?;
        let claimed = self
            .claim_orphan_blob_snapshot_rows(&snapshots, older_than, recover_stale)
            .await?;
        Ok((claimed, remaining))
    }

    /// Claim orphan rows from a prior scan snapshot.
    ///
    /// Each row must still hold its snapshotted reference count. Active
    /// deletion claims are skipped unless `recover_stale` is true and the row
    /// is old enough for recovery.
    pub(crate) async fn claim_orphan_blob_snapshot_rows(
        &self,
        snapshots: &[(String, i64)],
        older_than: chrono::DateTime<chrono::Utc>,
        recover_stale: bool,
    ) -> S3Result<Vec<String>> {
        if snapshots.is_empty() {
            return Ok(Vec::new());
        }

        let txn = crate::storage::begin_write(&self.db)
            .await
            .map_err(S3Error::internal_error)?;

        let result: S3Result<Vec<String>> = async {
            let mut claimed = Vec::new();
            for (id, expected_refs) in snapshots {
                let mut query = entity::blob::Entity::update_many()
                    .col_expr(entity::blob::Column::Refs, Expr::value(BLOB_REF_DELETING))
                    .filter(entity::blob::Column::Id.eq(id.as_str()))
                    .filter(entity::blob::Column::Refs.eq(*expected_refs));
                if *expected_refs == BLOB_REF_DELETING {
                    if !recover_stale {
                        continue;
                    }
                    query = query.filter(entity::blob::Column::CreatedAt.lt(older_than));
                } else {
                    query = query
                        .filter(entity::blob::Column::Refs.ne(BLOB_REF_DELETING))
                        .filter(
                            Condition::any()
                                .add(entity::blob::Column::CreatedAt.lt(older_than))
                                .add(entity::blob::Column::Refs.lte(0)),
                        );
                }
                let updated = query.exec(&txn).await.map_err(S3Error::internal_error)?;
                if updated.rows_affected > 0 {
                    claimed.push(id.clone());
                } else if *expected_refs == BLOB_REF_DELETING {
                    let row = entity::blob::Entity::find_by_id(id.clone())
                        .one(&txn)
                        .await
                        .map_err(S3Error::internal_error)?;
                    if matches!(row, Some(model) if model.refs == BLOB_REF_DELETING
                        && model.created_at < older_than)
                    {
                        claimed.push(id.clone());
                    }
                }
            }
            claimed.sort_unstable();
            Ok(claimed)
        }
        .await;

        match result {
            Ok(claimed) => {
                txn.commit().await.map_err(S3Error::internal_error)?;
                Ok(claimed)
            }
            Err(err) => {
                txn.rollback().await.map_err(S3Error::internal_error)?;
                Err(err)
            }
        }
    }

    /// Delete selected orphan rows that are still claimed for deletion.
    #[instrument(skip(self, ids), level = "debug", err)]
    pub(crate) async fn delete_orphan_blob_rows(
        &self,
        ids: &[String],
        _older_than: chrono::DateTime<chrono::Utc>,
    ) -> S3Result<()> {
        for chunk in ids.chunks(Self::BLOB_DELETE_CHUNK) {
            entity::blob::Entity::delete_many()
                .filter(entity::blob::Column::Id.is_in(chunk.to_vec()))
                .filter(entity::blob::Column::Refs.eq(BLOB_REF_DELETING))
                .exec(&self.db)
                .await
                .map_err(S3Error::internal_error)?;
        }

        Ok(())
    }

    /// Stream every object version. Collect the referenced ids that are among
    /// `candidates`.
    async fn stream_object_blob_ids<'a>(
        &self,
        candidates: &'a HashSet<String>,
        out: &mut HashSet<&'a str>,
    ) -> S3Result<()> {
        let mut cursor: Option<(String, String, String)> = None;

        loop {
            let page = entity::object::Entity::find()
                .select_only()
                .columns([
                    entity::object::Column::BucketId,
                    entity::object::Column::Id,
                    entity::object::Column::VersionId,
                    entity::object::Column::Content,
                ])
                .apply_if(cursor.as_ref(), |query, (bucket, id, version)| {
                    // Keyset walk of the `(bucket_id, id, version_id)` primary
                    // key: "strictly after" the last row, never a rescan.
                    query.filter(
                        Condition::any()
                            .add(entity::object::Column::BucketId.gt(bucket.clone()))
                            .add(
                                Condition::all()
                                    .add(entity::object::Column::BucketId.eq(bucket.clone()))
                                    .add(entity::object::Column::Id.gt(id.clone())),
                            )
                            .add(
                                Condition::all()
                                    .add(entity::object::Column::BucketId.eq(bucket.clone()))
                                    .add(entity::object::Column::Id.eq(id.clone()))
                                    .add(entity::object::Column::VersionId.gt(version.clone())),
                            ),
                    )
                })
                .order_by_asc(entity::object::Column::BucketId)
                .order_by_asc(entity::object::Column::Id)
                .order_by_asc(entity::object::Column::VersionId)
                .limit(Self::BLOB_SCAN_BATCH)
                .into_tuple::<(String, String, String, serde_json::Value)>()
                .all(&self.db)
                .await
                .map_err(S3Error::internal_error)?;

            let last = match page.last() {
                Some(last) => (last.0.clone(), last.1.clone(), last.2.clone()),
                None => break,
            };
            cursor = Some(last);

            for (_, _, _, content) in page {
                collect_referenced_ids(&content, candidates, out);
            }
        }

        Ok(())
    }

    /// Stream every in-progress multipart upload. Collect the referenced ids
    /// that are among `candidates`.
    async fn stream_multipart_blob_ids<'a>(
        &self,
        candidates: &'a HashSet<String>,
        out: &mut HashSet<&'a str>,
    ) -> S3Result<()> {
        let mut cursor: Option<(String, String, String)> = None;

        loop {
            let page = entity::multipart_upload_state::Entity::find()
                .select_only()
                .columns([
                    entity::multipart_upload_state::Column::BucketId,
                    entity::multipart_upload_state::Column::ObjectId,
                    entity::multipart_upload_state::Column::UploadId,
                    entity::multipart_upload_state::Column::Content,
                ])
                .apply_if(cursor.as_ref(), |query, (bucket, object_id, upload_id)| {
                    query.filter(
                        Condition::any()
                            .add(
                                entity::multipart_upload_state::Column::BucketId.gt(bucket.clone()),
                            )
                            .add(
                                Condition::all()
                                    .add(
                                        entity::multipart_upload_state::Column::BucketId
                                            .eq(bucket.clone()),
                                    )
                                    .add(
                                        entity::multipart_upload_state::Column::ObjectId
                                            .gt(object_id.clone()),
                                    ),
                            )
                            .add(
                                Condition::all()
                                    .add(
                                        entity::multipart_upload_state::Column::BucketId
                                            .eq(bucket.clone()),
                                    )
                                    .add(
                                        entity::multipart_upload_state::Column::ObjectId
                                            .eq(object_id.clone()),
                                    )
                                    .add(
                                        entity::multipart_upload_state::Column::UploadId
                                            .gt(upload_id.clone()),
                                    ),
                            ),
                    )
                })
                .order_by_asc(entity::multipart_upload_state::Column::BucketId)
                .order_by_asc(entity::multipart_upload_state::Column::ObjectId)
                .order_by_asc(entity::multipart_upload_state::Column::UploadId)
                .limit(Self::BLOB_SCAN_BATCH)
                .into_tuple::<(String, String, String, serde_json::Value)>()
                .all(&self.db)
                .await
                .map_err(S3Error::internal_error)?;

            let last = match page.last() {
                Some(last) => (last.0.clone(), last.1.clone(), last.2.clone()),
                None => break,
            };
            cursor = Some(last);

            for (_, _, _, content) in page {
                collect_referenced_ids(&content, candidates, out);
            }
        }

        Ok(())
    }
}

/// Collect the ids a `content` document points at. Keep only candidates for
/// removal.
///
/// The two shapes differ. An object uses `{"item": [{"id": ...}]}`. An
/// upload uses `{"<part>": {"metadata_items": [{"id": ...}]}}`.
fn collect_referenced_ids<'a>(
    content: &serde_json::Value,
    candidates: &'a HashSet<String>,
    out: &mut HashSet<&'a str>,
) {
    match content {
        serde_json::Value::Object(map) => {
            for (key, value) in map {
                if key == "id"
                    && let serde_json::Value::String(id) = value
                    // The canonical string is borrowed from `candidates`,
                    // so nothing in the walk outlives that set.
                    && let Some(canonical) = candidates.get(id.as_str())
                {
                    out.insert(canonical.as_str());
                    continue;
                }
                collect_referenced_ids(value, candidates, out);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_referenced_ids(item, candidates, out);
            }
        }
        _ => {}
    }
}
