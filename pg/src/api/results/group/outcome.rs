use crate::{
    api::results::Row,
    port::replies::{self, ReplyFailure},
};
use o3::mem::rc;
use std::task::Poll;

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
        Self::Failed(ReplyFailure::Failed(cause.into()))
    }
}

impl<'p, 'd, T> From<crate::Node<'p, 'd>> for Outcome<Row<'p, 'd, T>, ReplyFailure<'d>> {
    fn from(node: crate::Node<'p, 'd>) -> Self {
        Self::Completed(Row::from(node))
    }
}
