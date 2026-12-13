use crate::protocol::{
    encode,
    encode::bind::owned,
    value::encode::{Literal, Param, Values, bind},
};
use crate::schema::{self, TypedQuery};
use crate::{
    api::Wire,
    port::{Instance, requests::Storage},
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool::{self, pattern};
use std::{borrow::Borrow, marker::PhantomData};

pub trait Sealed: Sized {
    const COUNT: usize;
    const MAX_WIRE: usize;
    type Frame<Q: TypedQuery, const CLOSE: bool>: for<'d> Wire<'d>;

    fn write<Q: TypedQuery>(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error>;
    fn fill<Q: TypedQuery>(&self, fields: pattern::Field<'_, '_, Values<Self>>);
    fn frame<'p, Q: TypedQuery, I: Instance, const CLOSE: bool>(
        storage: &Storage<I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Frame<Q, CLOSE>, crate::Error>;
}

const fn parameter<Q: TypedQuery, P: Param + ?Sized>(index: usize) -> Result<(), encode::Error> {
    let expected = Q::PARAM_OIDS[index];
    if expected != P::OID {
        return Err(encode::Error::ParameterOid {
            index,
            expected,
            actual: P::OID,
        });
    }
    let expected = schema::format_at(Q::PARAM_FORMAT_CODES, index);
    if expected != P::FORMAT {
        return Err(encode::Error::ParameterEncoding {
            index,
            expected,
            actual: P::FORMAT,
        });
    }
    Ok(())
}

impl Sealed for () {
    const COUNT: usize = 0;
    const MAX_WIRE: usize = 0;
    type Frame<Q: TypedQuery, const CLOSE: bool> = Literal<Q, CLOSE>;

    fn write<Q: TypedQuery>(&self, _: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        Ok(())
    }

    fn fill<Q: TypedQuery>(&self, _: pattern::Field<'_, '_, Values<Self>>) {
        const { assert!(<Values<Self> as pattern::Bound>::MAX == 0) }
    }

    fn frame<'p, Q: TypedQuery, I: Instance, const CLOSE: bool>(
        _: &Storage<I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Frame<Q, CLOSE>, crate::Error> {
        let _ = bind::<Q>(params.borrow());
        Ok(Literal(PhantomData))
    }
}

impl<P: Param + ?Sized, T: Sealed> Sealed for (&P, T) {
    const COUNT: usize = T::COUNT + 1;
    const MAX_WIRE: usize = P::MAX_WIRE.saturating_add(T::MAX_WIRE);
    type Frame<Q: TypedQuery, const CLOSE: bool> = NonEmpty<pool::Span>;

    fn frame<'p, Q: TypedQuery, I: Instance, const CLOSE: bool>(
        storage: &Storage<I>,
        params: impl Borrow<Q::Params<'p>>,
    ) -> Result<Self::Frame<Q, CLOSE>, crate::Error> {
        owned::<Q, _, CLOSE, 1>(storage.acquire()?, [params])
    }

    fn write<Q: TypedQuery>(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        admit::<Q, P, Self>();
        self.0.payload(out)?;
        self.1.write::<Q>(out)
    }

    fn fill<Q: TypedQuery>(&self, fields: pattern::Field<'_, '_, Values<Self>>) {
        admit::<Q, P, Self>();
        self.1.fill::<Q>(fields.split(|head| self.0.bounded(head)));
    }
}

fn admit<Q: TypedQuery, P: Param + ?Sized, A: Sealed>() {
    const {
        match parameter::<Q, P>(Q::PARAM_OIDS.len() - A::COUNT) {
            Ok(value) => value,
            Err(_) => panic!("parameters"),
        }
    }
}
