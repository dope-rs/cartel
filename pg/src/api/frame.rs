use crate::{
    api::{Wire, traits::Sealed},
    port::{
        Instance,
        requests::{Buffer, Storage},
    },
    protocol::{
        encode::bind::owned,
        value::encode::{Parameters, sealed},
    },
    schema,
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool;
use std::borrow::Borrow;

type Values<'d, Q> = <<Q as schema::TypedQuery>::Params<'d> as Parameters<Q>>::Values<'d>;

pub trait Frame: Sealed {
    type Body<'d, Q: schema::TypedQuery, const CLOSE: bool>: Wire<'d>;

    fn try_acquire<I: Instance>(self, storage: &Storage<'_, I>) -> Result<Buffer, crate::Error>;

    fn typed<'d, 'p, Q: schema::TypedQuery, I: Instance, const CLOSE: bool>(
        self,
        storage: &Storage<'_, I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Body<'d, Q, CLOSE>, crate::Error>;
}

impl Frame for () {
    type Body<'d, Q: schema::TypedQuery, const CLOSE: bool> =
        <Values<'d, Q> as sealed::Sealed>::Frame<Q, CLOSE>;

    fn try_acquire<I: Instance>(self, storage: &Storage<'_, I>) -> Result<Buffer, crate::Error> {
        Ok(storage.acquire()?.erase())
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, I: Instance, const CLOSE: bool>(
        self,
        storage: &Storage<'_, I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Body<'d, Q, CLOSE>, crate::Error> {
        <Values<'d, Q> as sealed::Sealed>::frame::<Q, I, CLOSE>(storage, params)
    }
}

impl<J: Instance> Frame for Buffer<J> {
    type Body<'d, Q: schema::TypedQuery, const CLOSE: bool> = NonEmpty<pool::Span>;

    fn try_acquire<I: Instance>(self, _: &Storage<'_, I>) -> Result<Buffer, crate::Error> {
        Ok(self.erase())
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, I: Instance, const CLOSE: bool>(
        self,
        _: &Storage<'_, I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Body<'d, Q, CLOSE>, crate::Error> {
        owned::<Q, _, CLOSE, 1>(self, [params])
    }
}
