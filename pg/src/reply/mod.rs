use crate::{api, port::Disposition, protocol::frame::Payload};
use cartel_core::reply::{self, layout, recv::attach};
use dope::core::executor::task::wait;
use dope::{
    core::driver::route::KeyTag,
    manifold::client::{attempt, conn, conn::open},
};
use o3::{
    buffer::{resident, storage, storage::alloc},
    depot::capacity,
    mem::{
        credit::{self, fair},
        rc,
    },
};

pub use code::Code;
pub use context::Context;

mod code;
mod context;
pub mod owned;
pub(crate) mod raw;
pub mod server;

pub(crate) struct Plan<'input, S: ?Sized> {
    payload: Payload<'input, S>,
}

impl<'input, S: ?Sized> Plan<'input, S> {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.payload.as_slice()
    }

    pub(crate) fn parse(
        payload: Payload<'input, S>,
    ) -> Result<(Self, Scope, Disposition), crate::Error> {
        let (scope, effect) = server::Fields::try_classify(crate::protocol::Wire::from(&payload))
            .map_err(crate::Error::Protocol)?;
        Ok((Self { payload }, scope, effect))
    }
}

/// One PostgreSQL notification retained in one exact domain allocation.
#[repr(C)]
pub struct Notice<'d> {
    text: storage::Str<resident::Exact<'d>>,
    cut: u32,
    pid: u32,
}

impl<'d> Notice<'d> {
    pub(crate) fn try_new(
        fields: raw::Fields<'_>,
        pid: u32,
        budget: &resident::Budget<'d>,
    ) -> Result<Self, alloc::Error<credit::Error>> {
        let cut = fields.channel_len();
        let text = fields.try_compact(budget)?;
        Ok(Self { text, cut, pid })
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn channel(&self) -> &str {
        raw::notice(self).0
    }

    pub fn payload(&self) -> &str {
        raw::notice(self).1
    }

    pub(crate) fn bytes(&self) -> usize {
        self.text.len()
    }
}

const _: () = {
    assert!(size_of::<Notice<'_>>() == 2 * size_of::<usize>());
    assert!(align_of::<Notice<'_>>() == align_of::<usize>());
};

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Command,
    Connection,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pressure {
    Full {
        len: capacity::Count,
        capacity: layout::Entries,
    },
    Capacity {
        lane: reply::raw::LaneIndex,
        axis: fair::Axis<2>,
        required: usize,
        available: usize,
    },
    Queue {
        queued: usize,
        required: usize,
        available: usize,
    },
}

const _: () = {
    assert!(size_of::<Pressure>() == 4 * size_of::<usize>());
    assert!(align_of::<Pressure>() == align_of::<usize>());
    assert!(size_of::<Pressure>() + size_of::<usize>() == size_of::<attach::Error>());
};

pub enum Error<'d, const ID: u8 = 0> {
    Driver(crate::Error),
    Wait(wait::Error<'d>),
    Admission {
        conn: conn::Id<'d, KeyTag<ID>>,
        cause: Pressure,
        error: wait::Error<'d>,
    },
    Open(Open<'d, ID>),
    Pinned(api::Target<'d, ID>),
    Server(server::Diagnostic<'d>),
}

/// Exact reply failures borrowed without moving retained wake or response owners.
#[derive(Debug)]
pub enum Kind<'a, 'd, const ID: u8 = 0> {
    Driver(&'a crate::Error),
    Wait(wait::Cause),
    Admission {
        conn: &'a conn::Id<'d, KeyTag<ID>>,
        cause: &'a Pressure,
        error: wait::Cause,
    },
    Open(&'a Open<'d, ID>),
    Pinned(&'a api::Target<'d, ID>),
    Server(server::Fields<'a, ()>),
}

impl<'d, const ID: u8> Error<'d, ID> {
    pub fn kind(&self) -> Kind<'_, 'd, ID> {
        match self {
            Self::Driver(error) => Kind::Driver(error),
            Self::Wait(error) => Kind::Wait(error.cause()),
            Self::Admission { conn, cause, error } => Kind::Admission {
                conn,
                cause,
                error: error.cause(),
            },
            Self::Open(error) => Kind::Open(error),
            Self::Pinned(target) => Kind::Pinned(target),
            Self::Server(error) => error.kind(),
        }
    }

    pub fn as_driver(&self) -> Option<&crate::Error> {
        match self {
            Self::Driver(error) => Some(error),
            Self::Wait(_)
            | Self::Admission { .. }
            | Self::Open(_)
            | Self::Pinned(_)
            | Self::Server(_) => None,
        }
    }

    pub fn target(&self) -> Option<api::Target<'d, ID>> {
        match self {
            Self::Pinned(target) => Some(*target),
            Self::Driver(_)
            | Self::Wait(_)
            | Self::Admission { .. }
            | Self::Open(_)
            | Self::Server(_) => None,
        }
    }

    pub fn as_server<'a>(&'a self) -> Option<&'a server::Diagnostic<'d>> {
        match self {
            Self::Server(error) => Some(error),
            Self::Driver(_)
            | Self::Wait(_)
            | Self::Admission { .. }
            | Self::Open(_)
            | Self::Pinned(_) => None,
        }
    }

    pub fn try_own(self) -> Result<owned::Error, (Self, owned::Cause)> {
        match self {
            Self::Driver(error) => Ok(owned::Error::Driver(error)),
            Self::Wait(error) => Err((Self::Wait(error), owned::Cause::Bound)),
            Self::Admission { conn, cause, error } => {
                Err((Self::Admission { conn, cause, error }, owned::Cause::Bound))
            }
            Self::Open(cause) => Err((Self::Open(cause), owned::Cause::Bound)),
            Self::Pinned(target) => Err((Self::Pinned(target), owned::Cause::Bound)),
            Self::Server(error) => match error.try_own() {
                Ok(error) => Ok(owned::Error::Server(error)),
                Err((error, cause)) => Err((Self::Server(error), owned::Cause::Allocation(cause))),
            },
        }
    }
}

impl<const ID: u8> From<crate::Error> for Error<'_, ID> {
    fn from(error: crate::Error) -> Self {
        Self::Driver(error)
    }
}

/// One permanently failed connection attempt with its branded identity.
#[derive(Clone, Copy, Debug)]
pub enum Open<'d, const ID: u8> {
    Transport {
        key: attempt::Id<'d, KeyTag<ID>>,
        cause: attempt::ConnectFault,
    },
    Exhaustion {
        key: attempt::Id<'d, KeyTag<ID>>,
        cause: open::Exhaustion,
    },
}

const _: () = {
    assert!(size_of::<Open<'_, 0>>() <= 4 * size_of::<usize>());
    assert!(align_of::<Open<'_, 0>>() == align_of::<usize>());
};

impl<const ID: u8> From<rc::Error> for Error<'_, ID> {
    fn from(cause: rc::Error) -> Self {
        Self::Driver(cause.into())
    }
}
