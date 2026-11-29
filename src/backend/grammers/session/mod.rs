use std::net::{Ipv4Addr, SocketAddrV4, SocketAddrV6};

use grammers_session::{BoxFuture, Session};
use tracing::instrument;

mod redb;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod sql;

use redb::RedbSession;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use sql::SqlSession;

/// A failure in the Telegram session store.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SessionStorageError {
    #[error("Store : {0}")]
    Store(#[from] crate::storage::StoreError),
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    #[error("SeaOrm : {0}")]
    SeaOrm(#[from] sea_orm::DbErr),
    #[error("IO : {0}")]
    IO(#[from] std::io::Error),
}

impl From<::redb::DatabaseError> for SessionStorageError {
    fn from(err: ::redb::DatabaseError) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

impl From<::redb::TransactionError> for SessionStorageError {
    fn from(err: ::redb::TransactionError) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

impl From<::redb::TableError> for SessionStorageError {
    fn from(err: ::redb::TableError) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

impl From<::redb::StorageError> for SessionStorageError {
    fn from(err: ::redb::StorageError) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

impl From<::redb::CommitError> for SessionStorageError {
    fn from(err: ::redb::CommitError) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

impl From<serde_json::Error> for SessionStorageError {
    fn from(err: serde_json::Error) -> Self {
        Self::Store(crate::storage::StoreError::from(err))
    }
}

#[repr(u8)]
enum PeerSubtype {
    UserSelf = 1,
    UserBot = 2,
    UserSelfBot = 3,
    Megagroup = 4,
    Broadcast = 8,
    Gigagroup = 12,
}

const DEFAULT_DC: i32 = 2;
const KNOWN_DC_OPTIONS: [grammers_session::types::DcOption; 5] = [
    grammers_session::types::DcOption {
        id: 1,
        ipv4: SocketAddrV4::new(Ipv4Addr::new(149, 154, 175, 53), 443),
        ipv6: SocketAddrV6::new(
            Ipv4Addr::new(149, 154, 175, 53).to_ipv6_compatible(),
            443,
            0,
            0,
        ),
        auth_key: None,
    },
    grammers_session::types::DcOption {
        id: 2,
        ipv4: SocketAddrV4::new(Ipv4Addr::new(149, 154, 167, 41), 443),
        ipv6: SocketAddrV6::new(
            Ipv4Addr::new(149, 154, 167, 41).to_ipv6_compatible(),
            443,
            0,
            0,
        ),
        auth_key: None,
    },
    grammers_session::types::DcOption {
        id: 3,
        ipv4: SocketAddrV4::new(Ipv4Addr::new(149, 154, 175, 100), 443),
        ipv6: SocketAddrV6::new(
            Ipv4Addr::new(149, 154, 175, 100).to_ipv6_compatible(),
            443,
            0,
            0,
        ),
        auth_key: None,
    },
    grammers_session::types::DcOption {
        id: 4,
        ipv4: SocketAddrV4::new(Ipv4Addr::new(149, 154, 167, 92), 443),
        ipv6: SocketAddrV6::new(
            Ipv4Addr::new(149, 154, 167, 92).to_ipv6_compatible(),
            443,
            0,
            0,
        ),
        auth_key: None,
    },
    grammers_session::types::DcOption {
        id: 5,
        ipv4: SocketAddrV4::new(Ipv4Addr::new(91, 108, 56, 104), 443),
        ipv6: SocketAddrV6::new(
            Ipv4Addr::new(91, 108, 56, 104).to_ipv6_compatible(),
            443,
            0,
            0,
        ),
        auth_key: None,
    },
];

/// Telegram `MTProto` session state over the selected metadata store.
pub(super) enum SessionStorage {
    Redb(RedbSession),
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    Sql(SqlSession),
}

impl SessionStorage {
    #[instrument(skip(store), level = "debug", err)]
    pub(super) async fn init(
        store: crate::storage::MetadataStore,
    ) -> Result<Self, SessionStorageError> {
        match store {
            crate::storage::MetadataStore::Redb(store) => {
                Ok(Self::Redb(RedbSession::init(store).await?))
            }
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            crate::storage::MetadataStore::Sql(db) => {
                Ok(Self::Sql(SqlSession::init((*db).clone()).await?))
            }
        }
    }
}

impl Session for SessionStorage {
    type Error = SessionStorageError;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        match self {
            Self::Redb(session) => session.home_dc_id(),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.home_dc_id(),
        }
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        match self {
            Self::Redb(session) => session.set_home_dc_id(dc_id),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.set_home_dc_id(dc_id),
        }
    }

    fn dc_option(
        &self,
        dc_id: i32,
    ) -> Result<Option<grammers_session::types::DcOption>, Self::Error> {
        match self {
            Self::Redb(session) => session.dc_option(dc_id),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.dc_option(dc_id),
        }
    }

    fn set_dc_option(
        &self,
        dc_option: &grammers_session::types::DcOption,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        match self {
            Self::Redb(session) => session.set_dc_option(dc_option),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.set_dc_option(dc_option),
        }
    }

    fn peer(
        &self,
        peer: grammers_session::types::PeerId,
    ) -> BoxFuture<'_, Result<Option<grammers_session::types::PeerInfo>, Self::Error>> {
        match self {
            Self::Redb(session) => session.peer(peer),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.peer(peer),
        }
    }

    fn cache_peer(
        &self,
        peer: &grammers_session::types::PeerInfo,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        match self {
            Self::Redb(session) => session.cache_peer(peer),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.cache_peer(peer),
        }
    }

    fn updates_state(
        &self,
    ) -> BoxFuture<'_, Result<grammers_session::types::UpdatesState, Self::Error>> {
        match self {
            Self::Redb(session) => session.updates_state(),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.updates_state(),
        }
    }

    fn set_update_state(
        &self,
        update_state: grammers_session::types::UpdateState,
    ) -> BoxFuture<'_, Result<(), Self::Error>> {
        match self {
            Self::Redb(session) => session.set_update_state(update_state),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            Self::Sql(session) => session.set_update_state(update_state),
        }
    }
}
