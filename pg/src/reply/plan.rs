use crate::{port::Disposition, protocol::frame::Payload, reply::server};
use o3::buffer::{self, hold};

pub(crate) struct Plan<'input, 'd, R: buffer::Cursor> {
    payload: Payload<'input, 'd, R>,
}

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Command,
    Connection,
    Unknown,
}

impl<'input, 'd, R: buffer::Cursor> Plan<'input, 'd, R> {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.payload.as_slice()
    }

    pub(crate) fn parse(
        payload: Payload<'input, 'd, R>,
    ) -> Result<(Self, Scope, Disposition), crate::Error>
    where
        R: hold::raw::Retain<'d>,
    {
        let (scope, disposition) =
            server::Fields::try_classify(payload.wire()).map_err(crate::Error::Protocol)?;
        Ok((Self { payload }, scope, disposition))
    }

    pub(crate) fn try_build(self) -> Result<server::Diagnostic<'d>, crate::Error>
    where
        R: hold::raw::Retain<'d>,
    {
        let payload = self
            .payload
            .into_inner()
            .bind(cartel_core::memory::RETENTION)
            .try_into()
            .map_err(crate::Error::ResponseRetention)?;
        Ok(server::Diagnostic { payload })
    }
}
