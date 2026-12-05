use crate::{port::Disposition, protocol::frame::Payload, reply::server};
use cartel_core::memory;
use o3::buffer::{hold, resident};
use std::mem::MaybeUninit;

pub(crate) struct Plan<'input, S: ?Sized> {
    payload: Payload<'input, S>,
}

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Command,
    Connection,
    Unknown,
}

impl<'input, S: ?Sized> Plan<'input, S> {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.payload.as_slice()
    }

    pub(crate) fn parse(
        payload: Payload<'input, S>,
    ) -> Result<(Self, Scope, Disposition), crate::Error> {
        let (scope, effect) =
            server::Fields::try_classify(payload.wire()).map_err(crate::Error::Protocol)?;
        Ok((Self { payload }, scope, effect))
    }

    pub(crate) fn try_build<'d>(
        self,
        budget: &resident::Budget<'d>,
    ) -> Result<server::Diagnostic<'d>, crate::Error>
    where
        S: hold::raw::Retain<'d>,
    {
        let source = self.payload.into_inner();
        let mut payload = MaybeUninit::uninit();
        if memory::RETENTION.can_share(source.len(), &source) {
            S::try_retain(source, budget, &mut payload)
        } else {
            S::try_copy(source, budget, &mut payload)
        }
        .map_err(crate::Error::ResponseRetention)?;
        // SAFETY: successful Retain initializes this payload exactly once; errors write nothing.
        let payload = unsafe { payload.assume_init() };
        Ok(server::Diagnostic { payload })
    }
}
