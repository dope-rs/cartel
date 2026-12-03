//! Outcomes of an explicitly synchronized group of PostgreSQL commands.

use crate::{port::replies, reply::server};
use o3::mem::rc;
use std::convert::Infallible;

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

/// Whether the group's terminating ReadyForQuery was observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Sync {
    Complete,
    Unobserved,
}

/// The protocol event to which a retained server diagnostic belongs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Position {
    Command(usize),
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

impl<'d> From<replies::ReplyFailure<'d>> for Outcome<Infallible, replies::ReplyFailure<'d>> {
    fn from(cause: replies::ReplyFailure<'d>) -> Self {
        match cause {
            error @ replies::ReplyFailure::Server(_) => Self::Failed(error),
            replies::ReplyFailure::GroupServer => Self::Server,
            replies::ReplyFailure::Failed(crate::Error::Skipped) => Self::Skipped,
            error @ replies::ReplyFailure::Failed(_) => Self::Interrupted(error),
        }
    }
}

impl From<rc::Error> for Outcome<Infallible, replies::ReplyFailure<'_>> {
    fn from(cause: rc::Error) -> Self {
        Self::Failed(replies::ReplyFailure::Failed(crate::Error::ResponseRetain(
            cause,
        )))
    }
}
