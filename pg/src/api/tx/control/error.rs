use crate::port::{Disposition, requests::cancel};
use dope::{
    core::driver::route::KeyTag,
    manifold::client::{
        conn,
        side::{self, registry},
    },
    net::link::egress::data,
};
use std::num::NonZero;

/// The observed connection state which prevented a cancellation request.
pub enum Inactive<'d, const ID: u8> {
    Vacant,
    Handshaking(conn::Id<'d, KeyTag<ID>>),
    Closing {
        target: conn::Id<'d, KeyTag<ID>>,
        cause: crate::Error,
        disposition: Disposition,
    },
}

/// Borrows the exact cancellation failure while its original owners remain held.
pub enum Kind<'a, 'd, const ID: u8> {
    Capacity {
        target: conn::Id<'d, KeyTag<ID>>,
        slots: NonZero<usize>,
    },
    Inactive {
        target: conn::Id<'d, KeyTag<ID>>,
        observed: &'a Inactive<'d, ID>,
    },
    Epoch {
        target: conn::Id<'d, KeyTag<ID>>,
        observed: conn::Id<'d, KeyTag<ID>>,
    },
    Reserve {
        target: conn::Id<'d, KeyTag<ID>>,
        cause: &'a registry::Rejected<'d, data::Frame<cancel::Wipe>, KeyTag<ID>>,
    },
    Delivery {
        target: conn::Id<'d, KeyTag<ID>>,
        cause: &'a side::Error,
    },
}

pub struct Error<'tx, 'd: 'tx, const ID: u8 = 0>(pub(super) Failure<'tx, 'd, ID>);

pub(super) enum Failure<'tx, 'd: 'tx, const ID: u8> {
    Backend(cancel::Rejected<'tx, 'd, ID>),
    Reserve {
        backend: cancel::Bound<'tx, 'd, ID>,
        cause: registry::Rejected<'d, data::Frame<cancel::Wipe>, KeyTag<ID>>,
    },
    Delivery {
        backend: cancel::Bound<'tx, 'd, ID>,
        cause: side::Error,
    },
}

impl<'d, const ID: u8> Error<'_, 'd, ID> {
    pub fn kind(&self) -> Kind<'_, 'd, ID> {
        match &self.0 {
            Failure::Backend(rejected) => match rejected {
                cancel::Rejected::Capacity { owner, slots } => Kind::Capacity {
                    target: owner.target(),
                    slots: *slots,
                },
                cancel::Rejected::Inactive { owner, observed } => Kind::Inactive {
                    target: owner.target(),
                    observed,
                },
                cancel::Rejected::Epoch { owner, observed } => Kind::Epoch {
                    target: owner.target(),
                    observed: *observed,
                },
            },
            Failure::Reserve { backend, cause } => Kind::Reserve {
                target: backend.target(),
                cause,
            },
            Failure::Delivery { backend, cause } => Kind::Delivery {
                target: backend.target(),
                cause,
            },
        }
    }
}
