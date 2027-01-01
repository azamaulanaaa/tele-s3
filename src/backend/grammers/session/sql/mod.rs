use std::{future::Future, ops::Deref};

use grammers_session::{
    BoxFuture, Session,
    types::{
        ChannelKind, ChannelState, DcOption, PeerAuth, PeerId, PeerInfo, PeerKind, UpdateState,
        UpdatesState,
    },
};
use sea_orm::{
    ActiveModelTrait, ActiveValue::NotSet, ColumnTrait, DatabaseConnection, EntityTrait, ExprTrait,
    QueryFilter, Set, TransactionTrait,
};
use tracing::{error, instrument};

use super::{DEFAULT_DC, KNOWN_DC_OPTIONS, PeerSubtype, SessionStorageError};

mod entity;

/// Telegram `MTProto` session state over one SQL database.
pub(crate) struct SqlSession {
    inner: DatabaseConnection,
}

impl SqlSession {
    #[instrument(skip(connection), level = "debug", err)]
    pub(super) async fn init(connection: DatabaseConnection) -> Result<Self, SessionStorageError> {
        Self::sync_table(&connection).await?;

        Ok(Self { inner: connection })
    }

    #[instrument(skip(connection), level = "debug", err)]
    async fn sync_table(connection: &DatabaseConnection) -> Result<(), sea_orm::DbErr> {
        connection
            .get_schema_registry(concat!(module_path!(), "::entity"))
            .sync(connection)
            .await?;

        Ok(())
    }

    /// Run a database future from a synchronous trait method.
    ///
    /// The session trait has synchronous methods. The service runs them on a
    /// multi-thread runtime. The code moves each call off the worker thread
    /// before it waits for the query. A current-thread runtime cannot service
    /// the query while this thread waits, so the call fails with a clear error.
    fn run_blocking<F, T>(&self, future: F) -> Result<T, SessionStorageError>
    where
        F: Future<Output = Result<T, SessionStorageError>> + Send,
        T: Send,
    {
        match tokio::runtime::Handle::try_current() {
            Ok(handle)
                if matches!(
                    handle.runtime_flavor(),
                    tokio::runtime::RuntimeFlavor::MultiThread
                ) =>
            {
                tokio::task::block_in_place(|| handle.block_on(future))
            }
            _ => Err(SessionStorageError::IO(std::io::Error::other(
                "the SQL session store needs a multi-thread Tokio runtime",
            ))),
        }
    }
}

impl Deref for SqlSession {
    type Target = DatabaseConnection;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Session for SqlSession {
    type Error = SessionStorageError;

    #[instrument(skip(self), level = "debug", ret)]
    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        let result = self.run_blocking(async {
            entity::dc_home::Entity::find()
                .one(&self.inner)
                .await
                .map(|v| v.map(|v| v.dc_id))
                .map_err(SessionStorageError::from)
        });

        match result {
            Ok(Some(v)) => Ok(v),
            Ok(None) => Ok(DEFAULT_DC),
            Err(e) => {
                error!(operation = "query_home_dc", error.type = "session_store", error.message = ?e, "Failed to query Home DC");

                Err(e)
            }
        }
    }

    #[instrument(skip(self), level = "debug")]
    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let txn = crate::storage::begin_write(&self.inner).await?;

            let _ = entity::dc_home::Entity::delete_many().exec(&txn).await?;
            let _ = entity::dc_home::ActiveModel { dc_id: Set(dc_id) }
                .insert(&txn)
                .await?;

            txn.commit().await?;

            Ok(())
        })
    }

    #[instrument(skip(self), level = "debug", ret)]
    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        let row: Option<entity::dc_option::Model> = self.run_blocking(async {
            entity::dc_option::Entity::find()
                .filter(entity::dc_option::Column::DcId.eq(dc_id))
                .one(&self.inner)
                .await
                .map_err(SessionStorageError::from)
        })?;

        let dc_option = row.and_then(|v| {
            let ipv4 = v.ipv4.parse();
            let ipv6 = v.ipv6.parse();

            let (Ok(ipv4), Ok(ipv6)) = (ipv4, ipv6) else {
                error!(
                    dc_id,
                    error.type = "corrupt_dc_option",
                    "Corrupted IP address in database. Ignoring row."
                );

                return None;
            };

            let auth_key = match v.auth_key {
                None => None,
                Some(bytes) => {
                    if let Ok(key) = bytes.try_into() {
                        Some(key)
                    } else {
                        error!(
                            dc_id,
                            error.type = "corrupt_dc_option",
                            "Corrupted auth key in database. Ignoring row."
                        );

                        return None;
                    }
                }
            };

            Some(DcOption {
                id: v.dc_id,
                ipv4,
                ipv6,
                auth_key,
            })
        });

        if dc_option.is_none() {
            let fallback = KNOWN_DC_OPTIONS
                .iter()
                .find(|dc_option| dc_option.id == dc_id)
                .cloned();

            return Ok(fallback);
        }

        Ok(dc_option)
    }

    #[instrument(skip(self), level = "debug")]
    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            let txn = crate::storage::begin_write(&self.inner).await?;

            entity::dc_option::Entity::delete_many()
                .filter(entity::dc_option::Column::DcId.eq(dc_option.id))
                .exec(&txn)
                .await?;
            entity::dc_option::ActiveModel {
                dc_id: Set(dc_option.id),
                ipv4: Set(dc_option.ipv4.to_string()),
                ipv6: Set(dc_option.ipv6.to_string()),
                auth_key: Set(dc_option.auth_key.map(|v| v.to_vec())),
            }
            .insert(&txn)
            .await?;

            txn.commit().await?;

            Ok(())
        })
    }

    #[instrument(skip(self), level = "debug", ret)]
    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move {
            let row = if let Some(dialog_id) = peer.bot_api_dialog_id() {
                entity::peer_info::Entity::find()
                    .filter(entity::peer_info::Column::PeerId.eq(dialog_id))
                    .one(&self.inner)
                    .await?
            } else {
                // Sentinel self-user id without a known identifier: find the
                // cached self user via its subtype bit instead. The bit test
                // must produce a boolean predicate on every SQL backend, and
                // both operands use the column's small integer type.
                entity::peer_info::Entity::find()
                    .filter(
                        entity::peer_info::Column::Subtype
                            .into_expr()
                            .bit_and(PeerSubtype::UserSelf as u8)
                            .ne(0u8),
                    )
                    .one(&self.inner)
                    .await?
            };

            let Some(row) = row else {
                return Ok(None);
            };

            Ok(Some(match peer.kind() {
                PeerKind::User => PeerInfo::User {
                    id: PeerId::user_unchecked(row.peer_id).bare_id_unchecked(),
                    auth: row.hash.map(PeerAuth::from_hash),
                    bot: row.subtype.map(|v| v & PeerSubtype::UserBot as u8 != 0),
                    is_self: row.subtype.map(|v| v & PeerSubtype::UserSelf as u8 != 0),
                },
                PeerKind::Chat => PeerInfo::Chat {
                    id: peer.bare_id_unchecked(),
                },
                PeerKind::Channel => PeerInfo::Channel {
                    id: peer.bare_id_unchecked(),
                    auth: row.hash.map(PeerAuth::from_hash),
                    kind: row.subtype.and_then(|s| {
                        if (s & PeerSubtype::Gigagroup as u8) == PeerSubtype::Gigagroup as u8 {
                            Some(ChannelKind::Gigagroup)
                        } else if s & PeerSubtype::Broadcast as u8 != 0 {
                            Some(ChannelKind::Broadcast)
                        } else if s & PeerSubtype::Megagroup as u8 != 0 {
                            Some(ChannelKind::Megagroup)
                        } else {
                            None
                        }
                    }),
                },
            }))
        })
    }

    #[instrument(skip(self), level = "debug")]
    fn cache_peer(&self, peer: &PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        let peer = peer.clone();
        Box::pin(async move {
            // Merge with any previously-cached info, as upstream's
            // `PeerInfo::extend_info` does: cached fields win, so a sparse
            // update never clears a known value.
            let peer = if let Some(mut existing) = self.peer(peer.id()).await? {
                existing.extend_info(&peer);
                existing
            } else {
                peer
            };

            let subtype = match &peer {
                PeerInfo::User { bot, is_self, .. } => {
                    match (bot.unwrap_or_default(), is_self.unwrap_or_default()) {
                        (true, true) => Some(PeerSubtype::UserSelfBot),
                        (true, false) => Some(PeerSubtype::UserBot),
                        (false, true) => Some(PeerSubtype::UserSelf),
                        (false, false) => None,
                    }
                }
                PeerInfo::Chat { .. } => None,
                PeerInfo::Channel { kind, .. } => kind.map(|kind| match kind {
                    ChannelKind::Megagroup => PeerSubtype::Megagroup,
                    ChannelKind::Broadcast => PeerSubtype::Broadcast,
                    ChannelKind::Gigagroup => PeerSubtype::Gigagroup,
                }),
            };

            let hash = peer.auth().map(grammers_session::types::PeerAuth::hash);

            let txn = crate::storage::begin_write(&self.inner).await?;

            entity::peer_info::Entity::delete_many()
                .filter(
                    entity::peer_info::Column::PeerId.eq(peer.id().bot_api_dialog_id_unchecked()),
                )
                .exec(&txn)
                .await?;
            entity::peer_info::ActiveModel {
                peer_id: Set(peer.id().bot_api_dialog_id_unchecked()),
                subtype: Set(subtype.map(|v| v as u8)),
                hash: Set(hash),
            }
            .insert(&txn)
            .await?;

            txn.commit().await?;

            Ok(())
        })
    }

    #[instrument(skip(self), level = "debug", ret)]
    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move {
            let txn = self.begin().await?;

            let update_state = entity::update_state::Entity::find().one(&txn).await?;
            let channels = entity::channel_state::Entity::find().all(&txn).await?;

            txn.commit().await?;

            let mut update_state = update_state.map_or_default(|v| UpdatesState {
                pts: v.pts,
                qts: v.qts,
                date: v.date,
                seq: v.seq,
                channels: Vec::new(),
            });
            update_state.channels = channels
                .into_iter()
                .map(|v| ChannelState {
                    id: v.peer_id,
                    pts: v.pts,
                })
                .collect();

            Ok(update_state)
        })
    }

    #[instrument(skip(self, update_state), level = "debug")]
    fn set_update_state(
        &self,
        update_state: UpdateState,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let txn = crate::storage::begin_write(&self.inner).await?;

            match update_state {
                UpdateState::All(updates_state) => {
                    entity::update_state::Entity::delete_many()
                        .exec(&txn)
                        .await?;
                    entity::update_state::ActiveModel {
                        id: NotSet,
                        pts: Set(updates_state.pts),
                        qts: Set(updates_state.qts),
                        date: Set(updates_state.date),
                        seq: Set(updates_state.seq),
                    }
                    .insert(&txn)
                    .await?;

                    entity::channel_state::Entity::delete_many()
                        .exec(&txn)
                        .await?;
                    let channel_states = updates_state
                        .channels
                        .into_iter()
                        .map(|v| entity::channel_state::ActiveModel {
                            peer_id: Set(v.id),
                            pts: Set(v.pts),
                        })
                        .collect::<Vec<_>>();
                    if !channel_states.is_empty() {
                        entity::channel_state::Entity::insert_many(channel_states)
                            .exec(&txn)
                            .await?;
                    }
                }
                UpdateState::Primary { pts, date, seq } => {
                    let update_state = entity::update_state::Entity::find().one(&txn).await?;

                    if let Some(existing) = update_state {
                        entity::update_state::ActiveModel {
                            id: Set(existing.id),
                            pts: Set(pts),
                            date: Set(date),
                            seq: Set(seq),
                            qts: NotSet,
                        }
                        .update(&txn)
                        .await?;
                    } else {
                        entity::update_state::ActiveModel {
                            id: NotSet,
                            pts: Set(pts),
                            date: Set(date),
                            seq: Set(seq),
                            qts: Set(0),
                        }
                        .insert(&txn)
                        .await?;
                    }
                }
                UpdateState::Secondary { qts } => {
                    let update_state = entity::update_state::Entity::find().one(&txn).await?;

                    if let Some(existing) = update_state {
                        entity::update_state::ActiveModel {
                            id: Set(existing.id),
                            pts: NotSet,
                            date: NotSet,
                            seq: NotSet,
                            qts: Set(qts),
                        }
                        .update(&txn)
                        .await?;
                    } else {
                        entity::update_state::ActiveModel {
                            id: NotSet,
                            pts: Set(0),
                            date: Set(0),
                            seq: Set(0),
                            qts: Set(qts),
                        }
                        .insert(&txn)
                        .await?;
                    }
                }
                UpdateState::Channel { id, pts } => {
                    entity::channel_state::Entity::delete_many()
                        .filter(entity::channel_state::Column::PeerId.eq(id))
                        .exec(&txn)
                        .await?;
                    entity::channel_state::ActiveModel {
                        peer_id: Set(id),
                        pts: Set(pts),
                    }
                    .insert(&txn)
                    .await?;
                }
            }

            txn.commit().await?;

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used, missing_docs)]

    use super::*;
    use sea_orm::Database;

    async fn session() -> SqlSession {
        let url = format!(
            "sqlite:file:session-{}?mode=memory&cache=shared",
            uuid::Uuid::new_v4()
        );
        let db = Database::connect(&url).await.expect("connect");

        SqlSession::init(db).await.expect("init")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn home_dc_defaults_and_round_trips() {
        let session = session().await;

        assert_eq!(session.home_dc_id().expect("default dc"), DEFAULT_DC);
        session.set_home_dc_id(4).await.expect("set dc");
        assert_eq!(session.home_dc_id().expect("stored dc"), 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn self_peer_lookup_uses_a_portable_bit_predicate() {
        let session = session().await;
        let self_id = PeerId::user_unchecked(42).bare_id_unchecked();
        session
            .cache_peer(&PeerInfo::User {
                id: self_id,
                auth: None,
                bot: Some(false),
                is_self: Some(true),
            })
            .await
            .expect("cache self user");

        let found = session
            .peer(PeerId::self_user())
            .await
            .expect("query self peer")
            .expect("cached self user");
        match found {
            PeerInfo::User { is_self, .. } => assert_eq!(is_self, Some(true)),
            other => panic!("expected a user peer, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_state_round_trips_and_merges() {
        let session = session().await;

        session
            .set_update_state(UpdateState::All(UpdatesState::default()))
            .await
            .expect("set empty");
        assert!(
            session
                .updates_state()
                .await
                .expect("get empty")
                .channels
                .is_empty(),
            "an empty channel set clears the stored channels"
        );

        session
            .set_update_state(UpdateState::All(UpdatesState {
                pts: 1,
                qts: 2,
                date: 3,
                seq: 4,
                channels: vec![ChannelState { id: 10, pts: 5 }],
            }))
            .await
            .expect("set all");

        let state = session.updates_state().await.expect("get all");
        assert_eq!((state.pts, state.qts, state.date, state.seq), (1, 2, 3, 4));
        assert_eq!(state.channels.len(), 1);

        session
            .set_update_state(UpdateState::Primary {
                pts: 6,
                date: 7,
                seq: 8,
            })
            .await
            .expect("set primary");
        let state = session.updates_state().await.expect("get primary");
        assert_eq!((state.pts, state.qts, state.date, state.seq), (6, 2, 7, 8));

        session
            .set_update_state(UpdateState::Secondary { qts: 9 })
            .await
            .expect("set secondary");
        session
            .set_update_state(UpdateState::Channel { id: 10, pts: 11 })
            .await
            .expect("set channel");

        let state = session.updates_state().await.expect("get final");
        assert_eq!(state.qts, 9);
        assert_eq!(
            state
                .channels
                .iter()
                .map(|channel| (channel.id, channel.pts))
                .collect::<Vec<_>>(),
            [(10, 11)]
        );
    }
}
