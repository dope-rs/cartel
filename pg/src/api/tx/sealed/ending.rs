use crate::api::tx::End;
use crate::{
    api::task::lease::Target as _,
    port::{
        self, Instance,
        ready::targets::{Finalizing, Transaction},
        replies::groups,
        requests::Boundary,
    },
    reply::Error,
};
use dope::{core::driver::schedule::clock::timer, manifold::network::conn::egress::NonEmpty};
use std::mem::{self, ManuallyDrop};

type Receiving<'port, 'd, const ID: u8> =
    port::raw::Receiving<'port, 'd, Finalizing<'d, ID>, [groups::raw::Owner<'port, 'd>; 0], 0>;

type Encoded<'port, 'd, const ID: u8> = port::raw::Transfer<
    'port,
    'd,
    Transaction<'d, ID>,
    NonEmpty<&'d [u8]>,
    Boundary,
    Finalizing<'d, ID>,
    0,
>;

#[repr(C, u8)]
pub(super) enum Ending<'port, 'd: 'port, const ID: u8> {
    Done,
    Initial(Transaction<'d, ID>, &'port End<'d>),
    Encoded(Encoded<'port, 'd, ID>),
    Receiving(Receiving<'port, 'd, ID>),
    Settling(Finalizing<'d, ID>, Error<'d, ID>),
    Rejected(Transaction<'d, ID>, timer::Exhausted),
}

impl<'port, 'd, const ID: u8> Ending<'port, 'd, ID> {
    pub(super) fn encoded(target: Transaction<'d, ID>, end: &End<'d>) -> Self {
        Self::Encoded(port::raw::Transfer {
            encoded: ManuallyDrop::new((target, end.0, end.1)),
        })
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
            Self::Encoded(encoded) => {
                // SAFETY: this variant retains the admitted transaction and its borrowed frame.
                unsafe { &encoded.encoded.0 }.abort::<true>(port, crate::Error::Closed);
                None
            }
            Self::Receiving(entry) => {
                entry.target.abort::<false>(port, cause);
                entry.terminal.retire();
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
