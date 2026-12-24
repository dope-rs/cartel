use crate::login::{self, keys, scram};
use aws_lc_rs::hmac;
use o3::data::bytes::write;
use std::{num, rc};

const BARE: &[u8; 5] = b"n=,r=";
/// `BARE` and our nonce, 24 letters
pub(super) const FIRST: usize = BARE.len() + 24;

pub(crate) struct Proof {
    pub(super) bind: Vec<u8>,
    pub(super) data: Vec<u8>,
    pub(super) phase: Phase,
}

pub(super) enum Phase {
    First,
    Wait(scram::Seed, usize),
    Busy(rc::Rc<keys::Job>, usize, num::NonZeroU32),
    Check(hmac::Tag),
    End,
}

impl Proof {
    pub(crate) fn begin(
        bind: login::Bind,
        out: &mut write::Window<'_>,
    ) -> Result<Self, login::Fault> {
        use dope_sys::System;
        use o3::data::bytes::{text::Base64, write::Scribe as _};
        let mut seed = [0; 18];
        System::fill(&mut seed).map_err(login::Fault::Random)?;
        let nonce: [u8; FIRST - BARE.len()] = Base64::spell(&seed);
        out.put((bind.head, (BARE, &nonce)))?;
        Ok(Self {
            bind: bind.text,
            data: [&BARE[..], &nonce, b","].concat(),
            phase: Phase::First,
        })
    }

    pub(super) fn nonce(&self) -> &[u8] {
        &self.data[BARE.len()..FIRST]
    }

    pub(crate) const fn is_busy(&self) -> bool {
        matches!(self.phase, Phase::Wait(..) | Phase::Busy(..))
    }
}
