use crate::api::task::sealed::storage::Storage;
use crate::api::tx::End;
use crate::{
    api::task::lease::Target as _,
    port::{
        self, Instance,
        ready::targets::{Finalizing, Transaction},
        requests::Boundary,
    },
    reply::Error,
};
use dope::core::driver::schedule::clock::timer;
use o3::base::Either;
use std::mem;

type Request<'port, 'd, const ID: u8> = Storage<
    (Transaction<'d, ID>, &'port End<'d>, Boundary),
    port::Receiving<'port, 'd, Finalizing<'d, ID>, 0, ID>,
    (),
>;

#[repr(C, u8)]
pub(super) enum Ending<'port, 'd: 'port, const ID: u8> {
    Done,
    Initial(Transaction<'d, ID>, &'port End<'d>),
    Request(Request<'port, 'd, ID>),
    Settling(Finalizing<'d, ID>, Error<'d, ID>),
    Rejected(Transaction<'d, ID>, timer::Exhausted),
}

impl<'port, 'd, const ID: u8> Ending<'port, 'd, ID> {
    pub(super) fn encoded(target: Transaction<'d, ID>, end: &'port End<'d>) -> Self {
        Self::Request(Storage::encoded((target, end, end.1), ()))
    }
    pub(super) fn abort<I: Instance>(
        &mut self,
        port: &port::Port<'d, I, ID>,
        cause: crate::Error,
    ) -> Option<Error<'d, ID>> {
        match mem::replace(self, Self::Done) {
            Self::Initial(target, _) | Self::Rejected(target, _) => {
                target.abort::<true>(port, cause);
                None
            }
            Self::Request(mut storage) => {
                match storage.select() {
                    Ok(Either::Left(mut encoded)) => {
                        let ((target, _, _), ()) = encoded.0.get_mut();
                        target.abort::<true>(port, crate::Error::Closed);
                    }
                    Ok(Either::Right(active)) => {
                        let (target, terminal, ()) = active.take();
                        target.abort::<false>(port, cause);
                        terminal.retire();
                    }
                    Err(error) => return Some(error.into()),
                }
                None
            }
            Self::Settling(target, first) => {
                target.abort::<true>(port, cause);
                Some(first)
            }
            Self::Done => None,
        }
    }
}
