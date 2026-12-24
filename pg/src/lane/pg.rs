use crate::{defaults, login};
use dope_manifold::desk;
use o3::proof::width;
use std::{marker, num};

pub struct Pg<S>(marker::PhantomData<S>);

impl<S> Pg<S> {
    /// one for questions, one for cancels
    pub(crate) const GROUPS: num::NonZeroU32 = <num::NonZeroU32 as width::Given<2>>::GIVEN;
}

impl<S: crate::Catalog> Pg<S> {
    /// the largest answer of a write, which must not fail for a number of ours
    pub(super) const WRITTEN: u32 = if S::MOST > defaults::WRITTEN {
        S::MOST
    } else {
        defaults::WRITTEN
    };
}

#[derive(Clone, Copy)]
pub struct Ask {
    pub(super) what: What,
    pub(super) depth: u8,
    pub(super) alone: bool,
    pub(super) gives: Gives,
    pub(super) index: u16,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Gives {
    Count,
    One,
    Rows,
}

impl Ask {
    pub(crate) const fn new(what: What, depth: u8) -> Self {
        Self {
            what,
            depth,
            alone: false,
            gives: Gives::Count,
            index: u16::MAX,
        }
    }

    pub(crate) fn stream<S, Q>(depth: u8) -> Self
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
    {
        Self {
            gives: Gives::Rows,
            index: crate::Stmt::index::<S, Q>(),
            ..Self::new(What::Stream, depth)
        }
    }

    pub(crate) fn query<S, Q, const HELD: bool>(depth: u8) -> Self
    where
        S: crate::Catalog + crate::Holds<Q::Model>,
        Q: for<'a> crate::Query<Params<'a>: crate::Args, Answer: crate::Answer>,
    {
        use crate::Answer;
        let what = const {
            use crate::stmt::look::Look;
            match crate::Stmt::of::<Q>().look {
                _ if !crate::Stmt::is_write::<Q>() => What::Read,
                Look::Ask(_) | Look::Yes(_) if !HELD => What::Look,
                _ => What::Write,
            }
        };
        Self {
            gives: const {
                match Q::Answer::COLUMNS.count() {
                    0 => Gives::Count,
                    _ if Q::Answer::ONE => Gives::One,
                    _ => Gives::Rows,
                }
            },
            index: crate::Stmt::index::<S, Q>(),
            ..Self::new(what, depth)
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum What {
    Read,
    Write,
    /// a write whose rows are read before its Sync
    Look,
    Stream,
    Begin,
    Commit,
    Rollback,
    Save,
    Release,
    /// ROLLBACK TO, ours: a savepoint was dropped
    Back,
    /// ROLLBACK, ours: a transaction was dropped
    Clean,
    Cancel,
}

impl What {
    pub(super) const fn is_word(self) -> bool {
        !matches!(self, Self::Read | Self::Write | Self::Look | Self::Stream)
    }
}

pub enum Reply {
    Done(u64),
    Unread(Box<crate::Error>),
    Refused(u32),
}

impl Reply {
    /// how many rows, or what the server said, which lies at the end of `bytes`
    pub(crate) fn count(self, bytes: &[u8]) -> Result<u64, crate::Error> {
        match self {
            Self::Done(count) => Ok(count),
            Self::Unread(cause) => Err(*cause),
            Self::Refused(size) => {
                use crate::Report;
                let (_, body) = bytes.split_at(bytes.len().saturating_sub(size as usize));
                Err(crate::Error::Database(Report::read(body)?))
            }
        }
    }
}

#[derive(Clone, Copy)]
pub enum Pin {
    Tx,
}

impl<S: crate::Catalog> desk::Pool for Pg<S> {
    type Query = Ask;
    type Reply = Reply;
    type Fault = crate::Fault;
    type Pin = Pin;
    type Own = login::State;
    const DEPTH: usize = defaults::FLIGHT;
    const ENDLESS: bool = false;
    const MOST: u32 = S::MOST;
    const UP: usize = defaults::QUESTION;
    const RETRY: desk::Retry = defaults::RETRY;
    const WARM: bool = false;
    const LEAN: bool = true;

    fn again(ask: &mut Ask) {
        ask.alone = true;
    }
}
