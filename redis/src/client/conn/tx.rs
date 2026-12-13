use crate::{
    client::{self, conn::Connection, ops::fixed},
    protocol::parser::frame::rows::{Ack, Rows},
    request::{
        self,
        batch::{self, Program},
    },
    value::reply::Failure,
};
use dope_fiber::task::Fiber;

#[derive(Debug)]
pub enum Error<E> {
    Begin(E),
    Queued { index: usize, cause: E },
    Exec(E),
}

impl<'d, const ID: u8> Error<crate::ReplyFailure<'_, 'd, ID>> {
    pub fn diagnostic(&self) -> Error<Failure<crate::Diagnostic<'_, 'd, ID>, &[u8]>> {
        match self {
            Self::Begin(error) => Error::Begin(error.diagnostic()),
            Self::Queued { index, cause } => Error::Queued {
                index: *index,
                cause: cause.diagnostic(),
            },
            Self::Exec(error) => Error::Exec(error.diagnostic()),
        }
    }

    pub(super) fn request(cause: request::Error) -> Self {
        Self::Exec(crate::Error::Request(cause).into())
    }
}

pub struct Transaction<'app, 's, 'd: 'app, B: ?Sized, const ID: u8>(
    pub(super) Connection<'app, 's, 'd, B, ID>,
);

impl<'app, 's: 'app, 'd: 's, B: ?Sized, const ID: u8> Transaction<'app, 's, 'd, B, ID> {
    pub fn discard(
        mut self,
    ) -> impl Fiber<'d, Output = Result<(), crate::ReplyFailure<'app, 'd, ID>>> {
        dope_fiber::fiber!('d => async move {
            let _: Ack = fixed(&mut self.0, b"*1\r\n$7\r\nDISCARD\r\n").await?;
            self.0.slot.release::<true>(self.0.as_ref());
            std::mem::forget(self);
            Ok(())
        })
    }

    pub fn transaction<const N: usize, P: Program, F: Rows<P::Shape>>(
        self,
        program: batch::Plan<P, F, N>,
    ) -> impl Fiber<'d, Output = client::Outcome<'s, 'app, 'd, P::Shape, F, ID>> {
        self.0.execute::<false, N, P, F>(program.0)
    }
}
