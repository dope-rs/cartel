//! Outcomes of an explicitly synchronized group of PostgreSQL commands.

use crate::{
    api::results::Row,
    port::replies::{self, ReplyFailure, groups::Ledger},
    reply::{Error, server},
};
use o3::mem::rc;
use std::task::Poll;

pub(in crate::api) mod raw;

/// What was established for one command before the group stopped.
///
/// A completed command does not establish that its transaction committed. The
/// group's synchronization result and diagnostics must also be considered.
#[derive(Debug)]
pub enum Outcome<T, E> {
    Completed(T),
    Failed(E),
    /// No command completion was observed before this exact connection or
    /// capacity failure was published to its response order.
    Interrupted(E),
    /// The group's diagnostics contain the exact server error for this command.
    Server,
    /// ReadyForQuery proved that PostgreSQL skipped this command after an error.
    Skipped,
    /// No command completion or protocol-proven skip was observed.
    Unobserved,
}

impl<T, E> Outcome<T, E> {
    pub(super) fn as_ref(&self) -> Outcome<&T, &E> {
        match self {
            Self::Completed(row) => Outcome::Completed(row),
            Self::Failed(error) => Outcome::Failed(error),
            Self::Interrupted(error) => Outcome::Interrupted(error),
            Self::Server => Outcome::Server,
            Self::Skipped => Outcome::Skipped,
            Self::Unobserved => Outcome::Unobserved,
        }
    }
}

/// The protocol event to which a retained server diagnostic belongs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Position {
    Command(u32),
    Sync,
    Recovery,
    Connection,
    Unknown,
}

/// A view borrowed from the group's retained diagnostic storage.
#[derive(Debug)]
pub struct Diagnostic<'a> {
    pub position: Position,
    pub fields: server::Fields<'a>,
}

impl<'d, T> From<Poll<Option<ReplyFailure<'d>>>> for Outcome<T, ReplyFailure<'d>> {
    fn from(reply: Poll<Option<ReplyFailure<'d>>>) -> Self {
        let cause = match reply {
            Poll::Ready(Some(cause)) => cause,
            Poll::Ready(None) => return Self::Failed(ReplyFailure::Failed(crate::Error::NotFound)),
            Poll::Pending => return Self::Unobserved,
        };
        match cause {
            error @ replies::ReplyFailure::Server(_) => Self::Failed(error),
            replies::ReplyFailure::GroupServer => Self::Server,
            replies::ReplyFailure::Failed(crate::Error::Skipped) => Self::Skipped,
            error @ replies::ReplyFailure::Failed(_) => Self::Interrupted(error),
        }
    }
}

impl<T> From<rc::Error> for Outcome<T, replies::ReplyFailure<'_>> {
    fn from(cause: rc::Error) -> Self {
        Self::Failed(replies::ReplyFailure::Failed(crate::Error::ResponseRetain(
            cause,
        )))
    }
}

impl<'p, 'd, T> From<crate::Node<'p, 'd>> for Outcome<Row<'p, 'd, T>, ReplyFailure<'d>> {
    fn from(node: crate::Node<'p, 'd>) -> Self {
        Self::Completed(Row::from(node))
    }
}

/// Every observed outcome and diagnostic from one unsuccessful Sync group.
///
/// `cause` retains admission, capacity, timeout or transport failures alongside
/// command and server failures, even when all commands completed before timeout.
#[repr(C)]
pub struct Failure<'port, 'd, T, const N: usize, const ID: u8 = 0> {
    rows: raw::Rows<Row<'port, 'd, T>, ReplyFailure<'d>, N>,
    diagnostics: Ledger<'port>,
    sync: Option<Result<(), Error<'d, ID>>>,
    cause: Option<Error<'d, ID>>,
}

impl<'port, 'd, T, const N: usize, const ID: u8> Failure<'port, 'd, T, N, ID> {
    pub fn outcomes(
        &self,
    ) -> impl ExactSizeIterator<Item = Outcome<&Row<'port, 'd, T>, &ReplyFailure<'d>>> {
        self.rows.iter()
    }

    pub fn outcome(&self, index: usize) -> Option<Outcome<&Row<'port, 'd, T>, &ReplyFailure<'d>>> {
        self.outcomes().nth(index)
    }

    pub fn diagnostics(&self) -> &Ledger<'port> {
        &self.diagnostics
    }

    pub fn sync(&self) -> Option<&Result<(), Error<'d, ID>>> {
        self.sync.as_ref()
    }

    /// A failure that ended admission or the caller's wait, including timeout.
    /// Any failure already posted to the Sync response remains separately available.
    pub fn cause(&self) -> Option<&Error<'d, ID>> {
        self.cause.as_ref()
    }

    /// Borrows the first exact server diagnostic associated with this command.
    pub fn diagnostic(&self, index: usize) -> Option<server::Fields<'_>> {
        self.diagnostics.command(index)
    }
}
