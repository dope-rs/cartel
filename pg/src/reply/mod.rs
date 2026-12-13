use crate::{api, port::Disposition, protocol::frame::Payload};
use cartel_core::{
    memory,
    reply::{layout, recv::attach, store::LaneIndex},
};
use dope::{
    core::driver::{result::SubmitError, route::KeyTag},
    manifold::client::{attempt, conn, conn::open},
};
use dope_fiber::task::wait;
use o3::{
    buffer::{
        View, hold, resident,
        storage::{self, text, text::tagged},
    },
    depot::capacity,
    mem::{credit::fair, rc},
};
use std::num::NonZero;

pub use code::Code;

mod code;
pub mod owned;
pub mod server;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Context<'a> {
    pub detail: Option<&'a str>,
    pub hint: Option<&'a str>,
    pub position: Option<NonZero<u32>>,
    pub inner_position: Option<NonZero<u32>>,
    pub inner_query: Option<&'a str>,
    pub location: Option<&'a str>,
    pub origin: Origin<'a>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Origin<'a> {
    pub schema: Option<&'a str>,
    pub table: Option<&'a str>,
    pub column: Option<&'a str>,
    pub data_type: Option<&'a str>,
    pub constraint: Option<&'a str>,
    pub file: Option<&'a str>,
    pub line: Option<NonZero<u32>>,
    pub routine: Option<&'a str>,
}

const _: () = {
    let fields = 11 * size_of::<Option<&str>>() + 3 * size_of::<Option<NonZero<u32>>>();
    assert!(size_of::<Context<'_>>() == fields.next_multiple_of(align_of::<Context<'_>>()));
};

pub(crate) struct Plan<'input, S: ?Sized> {
    payload: tagged::Record<View<'input, S>, b'C', { Code::LEN }>,
}

impl<'input, S: ?Sized> Plan<'input, S> {
    pub(crate) fn message(&self) -> &tagged::Record<View<'input, S>, b'C', { Code::LEN }> {
        &self.payload
    }

    pub(crate) fn parse(
        payload: Payload<'input, S>,
    ) -> Result<(Self, Scope, Disposition), crate::Error> {
        server::Fields::try_parse(payload.into_inner()).map_err(crate::Error::Protocol)
    }

    pub(crate) fn try_build<'d>(
        self,
        budget: &resident::Budget<'d, S::Payer>,
    ) -> Result<server::Diagnostic<resident::State<'d>>, crate::Error>
    where
        S: hold::raw::Retain<'d>,
    {
        let payload = self
            .payload
            .try_hold(*budget, memory::RETENTION)
            .map_err(crate::Error::ResponseRetention)?;
        Ok(server::Diagnostic { payload })
    }
}

/// One PostgreSQL notification retained in one exact domain allocation.
#[repr(transparent)]
pub struct Notice<'d>(pub(crate) text::Fold<storage::Str<resident::Exact<'d>>, u32, u32>);

impl Notice<'_> {
    pub fn pid(&self) -> u32 {
        *self.0.data()
    }

    pub fn channel(&self) -> &str {
        self.0.parts().0
    }

    pub fn payload(&self) -> &str {
        self.0.parts().1
    }

    pub(crate) fn bytes(&self) -> usize {
        self.0.len()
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
        lane: LaneIndex,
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
    Decode(crate::Error),
    Wait(wait::Error<'d>),
    Admission {
        conn: conn::Id<'d, KeyTag<ID>>,
        cause: Pressure,
        error: wait::Error<'d>,
    },
    Open(Open<'d, ID>),
    Pinned(api::Target<'d, ID>),
    Server(server::Diagnostic<resident::State<'d>>),
}

/// Exact reply failures borrowed without moving retained wake or response owners.
#[derive(Debug)]
pub enum Kind<'a, 'd, const ID: u8 = 0> {
    Driver(&'a crate::Error),
    Decode(&'a crate::Error),
    Wait(wait::Cause),
    Admission {
        conn: &'a conn::Id<'d, KeyTag<ID>>,
        cause: &'a Pressure,
        error: wait::Cause,
    },
    Open(&'a Open<'d, ID>),
    Pinned(&'a api::Target<'d, ID>),
    Server(server::Fields<'a, 0>),
}

impl<'d, const ID: u8> Error<'d, ID> {
    pub fn kind(&self) -> Kind<'_, 'd, ID> {
        match self {
            Self::Driver(error) => Kind::Driver(error),
            Self::Decode(error) => Kind::Decode(error),
            Self::Wait(error) => Kind::Wait(error.cause()),
            Self::Admission { conn, cause, error } => Kind::Admission {
                conn,
                cause,
                error: error.cause(),
            },
            Self::Open(error) => Kind::Open(error),
            Self::Pinned(target) => Kind::Pinned(target),
            Self::Server(error) => Kind::Server(error.primary()),
        }
    }

    pub fn as_driver(&self) -> Option<&crate::Error> {
        match self {
            Self::Driver(error) => Some(error),
            _ => None,
        }
    }

    pub fn target(&self) -> Option<api::Target<'d, ID>> {
        match self {
            Self::Pinned(target) => Some(*target),
            _ => None,
        }
    }

    pub fn as_server(&self) -> Option<&server::Diagnostic<resident::State<'d>>> {
        match self {
            Self::Server(error) => Some(error),
            _ => None,
        }
    }

    pub fn try_own(self) -> Result<owned::Error, (Self, owned::Cause)> {
        match self {
            Self::Driver(error) => Ok(owned::Error::Driver(error)),
            Self::Decode(error) => Ok(owned::Error::Decode(error)),
            Self::Wait(_) | Self::Admission { .. } | Self::Open(_) | Self::Pinned(_) => {
                Err((self, owned::Cause::Bound))
            }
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
    let size = size_of::<Open<'_, 0>>();
    if size_of::<SubmitError>() == 1 {
        assert!(size <= 4 * size_of::<usize>());
    } else {
        assert!(size_of::<attempt::ConnectFault>() == 4 * size_of::<usize>());
        assert!(size <= size_of::<(attempt::Id<'_>, attempt::ConnectFault, u8)>());
    }
    assert!(align_of::<Open<'_, 0>>() == align_of::<usize>());
};

impl<const ID: u8> From<rc::Error> for Error<'_, ID> {
    fn from(cause: rc::Error) -> Self {
        Self::Driver(cause.into())
    }
}
