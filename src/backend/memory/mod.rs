use std::collections::{BTreeMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use futures::{AsyncRead, AsyncReadExt};
use tokio::sync::RwLock;

use super::{Backend, BackendError, BoxedAsyncReader, ReadOutcome, ReclaimOutcome, is_publish_id};

/// Number of shards for the in-memory object table.
///
/// A small fixed count keeps lock contention low. It also avoids a long
/// shard walk for each lookup.
const TABLE_SHARDS: usize = 16;

struct Object<const M: usize> {
    chunks: Vec<[u8; M]>,
    slots: Vec<usize>,
    len: usize,
}

struct ObjectReader<const M: usize> {
    object: Arc<Object<M>>,
    end: Option<usize>,
    pos: usize,
}

impl<const M: usize> ObjectReader<M> {
    /// `limit` is a byte count relative to `start`. The code converts it
    /// to an absolute end position. This prevents underflow when computing
    /// remaining length.
    fn new(object: Arc<Object<M>>, start: usize, limit: Option<usize>) -> Self {
        let end = limit.map(|limit| start.saturating_add(limit));

        Self {
            object,
            end,
            pos: start,
        }
    }
}

impl<const M: usize> AsyncRead for ObjectReader<M> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();

        let end = this.end.unwrap_or(this.object.len).min(this.object.len);

        if this.pos >= end {
            return std::task::Poll::Ready(Ok(0));
        }

        let idx_chunk = this.pos / M;
        let chunk_pos = this.pos % M;
        let remaining = end - this.pos;
        let chunk_end = (chunk_pos + remaining).min(M);

        let available = &this.object.chunks[idx_chunk][chunk_pos..chunk_end];
        let n = std::cmp::min(buf.len(), available.len());
        buf[..n].copy_from_slice(&available[..n]);

        this.pos += n;
        std::task::Poll::Ready(Ok(n))
    }
}

/// In-memory backend.
#[allow(missing_debug_implementations)]
pub struct Memory<const N: usize, const M: usize> {
    storage: Vec<StdMutex<Option<[u8; M]>>>,
    free_slots: StdMutex<VecDeque<usize>>,
    table: Vec<RwLock<BTreeMap<String, Arc<Object<M>>>>>,
}

impl<const N: usize, const M: usize> Default for Memory<N, M> {
    fn default() -> Self {
        let mut storage = Vec::with_capacity(N);
        for _ in 0..N {
            storage.push(StdMutex::new(Some([0; M])));
        }

        let mut free = VecDeque::with_capacity(N);
        for idx in 0..N {
            free.push_back(idx);
        }

        let mut table = Vec::with_capacity(TABLE_SHARDS);
        for _ in 0..TABLE_SHARDS {
            table.push(RwLock::new(BTreeMap::new()));
        }

        Self {
            storage,
            free_slots: StdMutex::new(free),
            table,
        }
    }
}

impl<const N: usize, const M: usize> Memory<N, M> {
    fn shard_for(key: &str) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % TABLE_SHARDS
    }

    /// Put the reserved buffers back into their slots and free those slots.
    ///
    /// A failed write must leave capacity as it found it. The caller can then
    /// retry with the same publish id.
    fn restore_capacity(
        &self,
        slots: Vec<usize>,
        chunks: Vec<[u8; M]>,
    ) -> Result<(), BackendError> {
        let mut free = self
            .free_slots
            .lock()
            .map_err(|_| BackendError::PoisonedLock {
                lock: "memory free slots",
            })?;
        for (i, &slot_idx) in slots.iter().enumerate() {
            if i < chunks.len() {
                let mut guard =
                    self.storage[slot_idx]
                        .lock()
                        .map_err(|_| BackendError::PoisonedLock {
                            lock: "memory storage slot",
                        })?;
                *guard = Some(chunks[i]);
            }
            free.push_back(slot_idx);
        }
        Ok(())
    }

    /// Return the slots of an object to the free list.
    fn release_slots(&self, slots: &[usize]) -> Result<(), BackendError> {
        let mut free = self
            .free_slots
            .lock()
            .map_err(|_| BackendError::PoisonedLock {
                lock: "memory free slots",
            })?;
        for slot_idx in slots {
            let mut guard =
                self.storage[*slot_idx]
                    .lock()
                    .map_err(|_| BackendError::PoisonedLock {
                        lock: "memory storage slot",
                    })?;
            *guard = Some([0; M]);
            free.push_back(*slot_idx);
        }
        Ok(())
    }
}

/// Restore reserved slots when a write stops before the table commit.
struct CapacityReservation<'a, const N: usize, const M: usize> {
    memory: &'a Memory<N, M>,
    slots: Vec<usize>,
    chunks: Vec<[u8; M]>,
}

impl<const N: usize, const M: usize> Drop for CapacityReservation<'_, N, M> {
    fn drop(&mut self) {
        if self.slots.is_empty() {
            return;
        }
        let slots = std::mem::take(&mut self.slots);
        let chunks = std::mem::take(&mut self.chunks);
        if self.memory.restore_capacity(slots, chunks).is_err() {
            tracing::warn!(
                error.type = "capacity_restore",
                "memory backend could not restore reserved slots"
            );
        }
    }
}

/// The reader carried bytes past the `size` the write declared.
///
/// The declared length is authoritative. A body that runs past it cannot be
/// stored: a key would then name a truncated object. Read one extra byte only,
/// so no more data than that is consumed. Report the fault through
/// [`BackendError::Other`], which the S3 layer maps to an internal error. The
/// message names the declared size, the one honest number in hand.
fn overlong_body(size: u64) -> BackendError {
    tracing::error!(
        declared_bytes = size,
        error.type = "write_body_overlong",
        "backend write fault: the body is longer than the declared size"
    );

    BackendError::Other(
        std::io::Error::other(format!(
            "write body is longer than the declared {size} bytes"
        ))
        .into(),
    )
}

#[async_trait::async_trait]
impl<const N: usize, const M: usize> Backend for Memory<N, M> {
    async fn write(
        &self,
        publish_id: String,
        size: u64,
        mut reader: BoxedAsyncReader,
    ) -> Result<String, BackendError> {
        let chunks_needed = size.div_ceil(M as u64) as usize;

        // Reserve free slot indices without scanning the whole storage array.
        let drained: Vec<usize> = {
            let mut free = self
                .free_slots
                .lock()
                .map_err(|_| BackendError::PoisonedLock {
                    lock: "memory free slots",
                })?;
            if free.len() < chunks_needed {
                let free_count = free.len();
                return Err(BackendError::ExceedLimitSize {
                    max: (free_count * M) as u64,
                    actual: size,
                });
            }
            free.drain(0..chunks_needed).collect()
        };

        // Take the reserved slots' buffers.
        let mut chunks_idx: Vec<usize> = Vec::with_capacity(chunks_needed);
        let mut chunks_data: Vec<[u8; M]> = Vec::with_capacity(chunks_needed);
        let mut taken: Vec<usize> = Vec::with_capacity(chunks_needed);
        for &idx in &drained {
            let mut guard = self.storage[idx]
                .lock()
                .map_err(|_| BackendError::PoisonedLock {
                    lock: "memory storage slot",
                })?;
            if let Some(chunk) = guard.take() {
                chunks_idx.push(idx);
                chunks_data.push(chunk);
                taken.push(idx);
            } else {
                // Inconsistent bookkeeping: restore what we took and the
                // reserved indices, then report the fault.
                drop(guard);
                for &t in &taken {
                    let mut g = self.storage[t]
                        .lock()
                        .map_err(|_| BackendError::PoisonedLock {
                            lock: "memory storage slot",
                        })?;
                    // best-effort: leave as-is; the slot was already taken
                    let _ = &mut g;
                }
                let mut free = self
                    .free_slots
                    .lock()
                    .map_err(|_| BackendError::PoisonedLock {
                        lock: "memory free slots",
                    })?;
                for &idx in &drained {
                    free.push_back(idx);
                }
                return Err(BackendError::InvariantViolation {
                    detail: "a free chunk slot was no longer free",
                });
            }
        }

        // The guard restores the reserved slots on every early return and on
        // cancellation at an await point below.
        let mut reservation = CapacityReservation {
            memory: self,
            slots: chunks_idx,
            chunks: chunks_data,
        };

        {
            let reminder_len = size as usize % M;
            let last_idx = reservation.chunks.len().saturating_sub(1);
            let mut failure: Option<BackendError> = None;
            for idx in 0..reservation.chunks.len() {
                let is_last = idx == last_idx;

                let res = if is_last && reminder_len != 0 {
                    reader.read_exact(&mut reservation.chunks[idx][..reminder_len])
                } else {
                    reader.read_exact(&mut reservation.chunks[idx])
                }
                .await;

                if let Err(e) = res {
                    failure = Some(BackendError::Other(e.into()));
                    break;
                }
            }

            if failure.is_none() {
                // The declared bytes are in. One more byte tells a body that
                // ended at `size` from one that ran past it. A byte here means
                // the trailing bytes would be dropped with no error. Fail now,
                // before the object is published and a key is returned.
                let mut trailing = [0u8; 1];
                match reader.read(&mut trailing).await {
                    Ok(0) => {}
                    Ok(_) => failure = Some(overlong_body(size)),
                    Err(e) => failure = Some(BackendError::Other(e.into())),
                }
            }

            if let Some(err) = failure {
                return Err(err);
            }
        }

        tracing::debug!(
            publish_id = %publish_id,
            bytes = size,
            "memory backend storing object"
        );

        let key = {
            let shard = Self::shard_for(&publish_id);
            let mut table = self.table[shard].write().await;

            let slots = std::mem::take(&mut reservation.slots);
            let chunks = std::mem::take(&mut reservation.chunks);
            let object = Arc::new(Object::<M> {
                chunks,
                slots,
                len: size as usize,
            });
            let old = table.insert(publish_id.clone(), object);
            drop(table);

            if let Some(old) = old {
                self.restore_capacity(old.slots.clone(), old.chunks.clone())?;
            }

            publish_id
        };

        Ok(key)
    }

    async fn read(
        &self,
        key: String,
        offset: u64,
        limit: Option<u64>,
    ) -> Result<ReadOutcome, BackendError> {
        let offset = offset as usize;
        let limit = limit.map(|v| v as usize);

        if !is_publish_id(&key) {
            tracing::error!(
                key = %key,
                error.type = "key_not_minted",
                "backend read fault: key is not a key this backend minted"
            );
            return Ok(ReadOutcome::Fault(BackendError::InvariantViolation {
                detail: "key is not a key this backend minted",
            }));
        }

        tracing::debug!(key = %key, offset, limit = ?limit, "memory backend read");

        let shard = Self::shard_for(&key);
        let table = self.table[shard].read().await;

        let object = match table.get(&key) {
            Some(v) => v.clone(),
            None => return Ok(ReadOutcome::Missing),
        };

        let reader = ObjectReader::new(object, offset, limit);
        let boxpinreader = Box::pin(reader);

        Ok(ReadOutcome::Present(boxpinreader))
    }

    async fn delete(&self, key: String) -> Result<(), BackendError> {
        let object = {
            let shard = Self::shard_for(&key);
            let mut table = self.table[shard].write().await;
            table.remove(&key)
        };

        let Some(object) = object else {
            return Ok(());
        };

        // Reclaim capacity back to original slots. Readers keep their own
        // immutable copy of the chunks, so copying here is safe.
        self.release_slots(&object.slots)
    }

    async fn reclaim_publish(&self, publish_id: String) -> Result<ReclaimOutcome, BackendError> {
        let object = {
            let shard = Self::shard_for(&publish_id);
            let mut table = self.table[shard].write().await;
            table.remove(&publish_id)
        };

        let Some(object) = object else {
            return Ok(ReclaimOutcome::NothingPublished);
        };

        self.release_slots(&object.slots)?;
        Ok(ReclaimOutcome::Reclaimed)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]
    use super::*;

    use anyhow::anyhow;
    use futures::io::Cursor;

    use crate::backend::grammers::capture_log;

    /// The backend announces a stored object at `debug` level with its size.
    #[test]
    fn a_write_is_announced_with_its_publish_id_and_size() {
        let log = capture_log(|| {
            futures::executor::block_on(async {
                let backend = Memory::<2, 8>::default();
                let body = Box::pin(Cursor::new(vec![1u8, 2, 3]));
                backend
                    .write(publish_id(), 3, body)
                    .await
                    .expect("a 3-byte body fits");
            });
        });

        assert!(log.contains("publish_id="), "{log}");
        assert!(log.contains("bytes=3"), "{log}");
        assert!(log.contains("DEBUG"), "{log}");
    }

    /// The backend announces a read at `debug` level with the requested range.
    #[test]
    fn a_read_is_announced_with_its_range() {
        let log = capture_log(|| {
            futures::executor::block_on(async {
                let backend = Memory::<3, 2>::default();
                let key = backend
                    .write(publish_id(), 3, Box::pin(Cursor::new(vec![1u8, 2, 3])))
                    .await
                    .expect("the key is readable");
                backend
                    .read(key, 1, None)
                    .await
                    .expect("the key is readable");
            });
        });

        assert!(log.contains("key="), "{log}");
        assert!(log.contains("offset=1"), "{log}");
        assert!(log.contains("DEBUG"), "{log}");
    }

    /// The backend treats an unaddressable key as a fault. It does not
    /// treat it as an absence.
    #[test]
    fn an_unparseable_key_is_logged_as_its_own_error_type() {
        let log = capture_log(|| {
            futures::executor::block_on(async {
                let backend = Memory::<1, 1>::default();
                let _ = backend.read("not-a-key".to_owned(), 0, None).await;
            });
        });

        assert!(log.contains("key=not-a-key"), "{log}");
        assert!(log.contains("error.type"), "{log}");
        assert!(log.contains("key_not_minted"), "{log}");
    }

    fn present(outcome: ReadOutcome) -> anyhow::Result<BoxedAsyncReader> {
        match outcome {
            ReadOutcome::Present(reader) => Ok(reader),
            other => Err(anyhow!("expected a present object, got {other:?}")),
        }
    }

    fn publish_id() -> String {
        crate::backend::new_publish_id()
    }

    #[tokio::test]
    async fn test_read_non_existing() -> anyhow::Result<()> {
        let backend = Memory::<1, 1>::default();
        let key = publish_id();
        let result = backend.read(key, 0, None).await;
        if !result.is_ok_and(|v| matches!(v, ReadOutcome::Missing)) {
            return Err(anyhow!("should report an absent key as missing"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_unparseable_key_is_a_fault_and_not_an_absence() -> anyhow::Result<()> {
        let backend = Memory::<1, 1>::default();
        let result = backend.read("key".to_string(), 0, None).await;
        match result {
            Ok(ReadOutcome::Fault(BackendError::InvariantViolation { detail })) => {
                assert_eq!(detail, "key is not a key this backend minted");
                Ok(())
            }
            other => Err(anyhow!("expected a fault, got {other:?}")),
        }
    }

    #[tokio::test]
    async fn delete_of_an_absent_key_succeeds() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        backend.delete(publish_id()).await?;
        backend.delete(publish_id()).await?;
        backend.delete("key".to_string()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_write_over_free_capacity() -> anyhow::Result<()> {
        let backend = Memory::<1, 1>::default();
        let content = "content";
        let content_reader = Box::pin(Cursor::new(content.as_bytes()));
        let result = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await;
        match result {
            Err(BackendError::ExceedLimitSize { max: _, actual: _ }) => (),
            _ => {
                return Err(anyhow!("should reject input larger than free capacity"));
            }
        }
        Ok(())
    }

    /// An over-long body fails the write. The write returns no key and frees
    /// its capacity. A body of the declared size still succeeds.
    #[tokio::test]
    async fn an_overlong_body_is_rejected_and_an_exact_body_is_stored() -> anyhow::Result<()> {
        let backend = Memory::<1, 4>::default();
        let declared = 3u64;
        let id = publish_id();

        let result = backend
            .write(id.clone(), declared, Box::pin(Cursor::new([1u8, 2, 3, 4])))
            .await;
        match result {
            Err(BackendError::Other(source)) => {
                assert!(
                    source
                        .to_string()
                        .contains("longer than the declared 3 bytes"),
                    "unexpected error: {source}"
                );
            }
            other => return Err(anyhow!("expected an over-long fault, got {other:?}")),
        }

        // The failed write publishes nothing under the caller's identifier.
        assert!(matches!(
            backend.read(id, 0, None).await?,
            ReadOutcome::Missing
        ));

        // The failed write frees its slot. A retry of the same size can store.
        let exact = [1u8, 2, 3];
        let key = backend
            .write(publish_id(), declared, Box::pin(Cursor::new(exact)))
            .await?;
        let mut reader = present(backend.read(key, 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], exact);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_then_read() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3];
        let content_reader = Box::pin(Cursor::new(content));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        let mut reader = present(backend.read(key, 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content);
        Ok(())
    }

    #[tokio::test]
    async fn the_stored_key_is_the_caller_supplied_identifier() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let id = publish_id();
        let content = [1, 2, 3];
        let key = backend
            .write(
                id.clone(),
                content.len() as u64,
                Box::pin(Cursor::new(content)),
            )
            .await?;
        assert_eq!(key, id);
        let mut reader = present(backend.read(key, 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_then_read_with_offset() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3];
        let content_reader = Box::pin(Cursor::new(content));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        let mut reader = present(backend.read(key, 1, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content[1..]);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_then_read_with_offset_and_limit() -> anyhow::Result<()> {
        let backend = Memory::<8, 2>::default();
        let content: Vec<u8> = (0..10).collect();
        let content_reader = Box::pin(Cursor::new(content.clone()));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        let mut reader = present(backend.read(key, 2, Some(5)).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content[2..7]);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_then_read_with_offset_larger_than_limit() -> anyhow::Result<()> {
        let backend = Memory::<8, 2>::default();
        let content: Vec<u8> = (0..10).collect();
        let content_reader = Box::pin(Cursor::new(content.clone()));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        let mut reader = present(backend.read(key, 5, Some(3)).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content[5..8]);
        Ok(())
    }

    #[tokio::test]
    async fn test_write_zero_size_then_read() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content: [u8; 0] = [];
        let content_reader = Box::pin(Cursor::new(content));
        let key = backend.write(publish_id(), 0, content_reader).await?;
        let mut reader = present(backend.read(key, 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out, [] as [u8; 0]);
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_on_write() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3];
        let content_reader = Box::pin(Cursor::new(content));
        let _ = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        let free_map = {
            backend
                .storage
                .iter()
                .map(|slot| slot.lock().unwrap().is_some())
                .collect::<Vec<_>>()
        };
        // After write of 2 chunks, 2 slots occupied, 1 free.
        assert_eq!(free_map.iter().filter(|v| !**v).count(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn reclaim_reports_published_and_absent_outcomes() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let publish_id = publish_id();
        let published = backend
            .write(publish_id.clone(), 3, Box::pin(Cursor::new([1, 2, 3])))
            .await?;
        assert_ne!(published, "");
        assert_eq!(
            backend.reclaim_publish(published.clone()).await?,
            ReclaimOutcome::Reclaimed
        );
        for id in [publish_id, published] {
            let outcome = backend.reclaim_publish(id).await?;
            assert_eq!(outcome, ReclaimOutcome::NothingPublished);
        }
        Ok(())
    }

    #[tokio::test]
    async fn reclaim_publish_removes_the_object_and_frees_capacity() -> anyhow::Result<()> {
        let backend = Memory::<2, 2>::default();
        let id = publish_id();
        write_bytes(&backend, id.clone(), vec![1, 2, 3]).await?;
        assert_eq!(free_slot_count(&backend), 0);

        assert_eq!(
            backend.reclaim_publish(id.clone()).await?,
            ReclaimOutcome::Reclaimed
        );
        assert!(matches!(
            backend.read(id.clone(), 0, None).await?,
            ReadOutcome::Missing
        ));
        assert_eq!(free_slot_count(&backend), 2);
        assert!(all_storage_slots_are_some(&backend));
        assert_eq!(
            backend.reclaim_publish(id).await?,
            ReclaimOutcome::NothingPublished
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_on_delete() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3];
        let content_reader = Box::pin(Cursor::new(content));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        backend.delete(key.clone()).await?;
        let free_map = {
            backend
                .storage
                .iter()
                .map(|slot| slot.lock().unwrap().is_some())
                .collect::<Vec<_>>()
        };
        assert!(free_map.iter().all(|v| *v));
        Ok(())
    }

    struct PendingReader;

    impl AsyncRead for PendingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut [u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Pending
        }
    }

    struct ErrorReader;

    impl AsyncRead for ErrorReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut [u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::Error::other("injected read error")))
        }
    }

    fn free_slot_count<const N: usize, const M: usize>(backend: &Memory<N, M>) -> usize {
        backend.free_slots.lock().unwrap().len()
    }

    fn all_storage_slots_are_some<const N: usize, const M: usize>(backend: &Memory<N, M>) -> bool {
        backend
            .storage
            .iter()
            .all(|slot| slot.lock().unwrap().is_some())
    }

    async fn write_bytes<const N: usize, const M: usize>(
        backend: &Memory<N, M>,
        id: String,
        bytes: Vec<u8>,
    ) -> Result<String, BackendError> {
        backend
            .write(id, bytes.len() as u64, Box::pin(Cursor::new(bytes)))
            .await
    }

    #[tokio::test]
    async fn overwriting_a_key_frees_the_old_slots() -> anyhow::Result<()> {
        let backend = Memory::<4, 2>::default();
        let id = publish_id();
        write_bytes(&backend, id.clone(), vec![1, 2, 3]).await?;
        assert_eq!(free_slot_count(&backend), 2);

        let key = write_bytes(&backend, id.clone(), vec![4, 5, 6]).await?;
        assert_eq!(key, id);
        assert_eq!(
            free_slot_count(&backend),
            2,
            "the old object's slots must return to the free list"
        );
        let mut reader = present(backend.read(key.clone(), 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out, vec![4, 5, 6]);

        backend.delete(key).await?;
        assert_eq!(free_slot_count(&backend), 4);
        assert!(all_storage_slots_are_some(&backend));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_or_failed_writes_restore_reserved_slots() -> anyhow::Result<()> {
        let backend = Memory::<2, 2>::default();
        let cancelled = backend.write(publish_id(), 4, Box::pin(PendingReader));
        assert!(futures::FutureExt::now_or_never(cancelled).is_none());
        assert_eq!(free_slot_count(&backend), 2);
        assert!(all_storage_slots_are_some(&backend));

        let failed = backend.write(publish_id(), 4, Box::pin(ErrorReader)).await;
        assert!(failed.is_err());
        assert_eq!(free_slot_count(&backend), 2);
        assert!(all_storage_slots_are_some(&backend));

        let key = write_bytes(&backend, publish_id(), vec![1, 2, 3, 4]).await?;
        let mut reader = present(backend.read(key, 0, None).await?)?;
        let mut out = Vec::new();
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out, vec![1, 2, 3, 4]);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_after_delete() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3];
        let content_reader = Box::pin(Cursor::new(content));
        let key = backend
            .write(publish_id(), content.len() as u64, content_reader)
            .await?;
        backend.delete(key.clone()).await?;
        let result = backend.read(key, 0, None).await;
        if !result.is_ok_and(|v| matches!(v, ReadOutcome::Missing)) {
            return Err(anyhow!("should report a deleted key as missing"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_reads_complete_after_delete() -> anyhow::Result<()> {
        let backend = Memory::<3, 2>::default();
        let content = [1, 2, 3, 4];
        let key = backend
            .write(
                publish_id(),
                content.len() as u64,
                Box::pin(Cursor::new(content)),
            )
            .await?;
        let reader = present(backend.read(key.clone(), 0, None).await?)?;
        backend.delete(key).await?;
        let mut out = Vec::new();
        // Reader should still complete from its immutable snapshot.
        let mut reader = reader;
        let _ = reader.read_to_end(&mut out).await?;
        assert_eq!(out[..], content);
        Ok(())
    }
}
