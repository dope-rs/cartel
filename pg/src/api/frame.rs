use crate::{
    api::{Wire, traits::Sealed},
    protocol::encode::bind::owned,
    schema,
};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::pool;
use std::borrow::Borrow;

pub trait Frame: Sealed {
    type Body<'d, Q: schema::TypedQuery>: Wire<'d>;

    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error>;

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error>;
}

impl Frame for () {
    type Body<'d, Q: schema::TypedQuery> = Q::Wire<'d>;

    fn try_acquire(self, pool: &pool::Pool) -> Result<pool::Span, crate::Error> {
        pool.acquire().ok_or(crate::Error::RequestCapacity)
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        pool: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error> {
        <Q::Wire<'d> as Wire<'d>>::encode::<Q, P, CLOSE>(pool, params)
    }
}

impl Frame for pool::Span {
    type Body<'d, Q: schema::TypedQuery> = pool::Span;

    fn try_acquire(self, _: &pool::Pool) -> Result<pool::Span, crate::Error> {
        Ok(self)
    }

    fn typed<'d, 'p, Q: schema::TypedQuery, P: Borrow<Q::Params<'p>>, const CLOSE: bool>(
        self,
        _: &pool::Pool,
        params: P,
    ) -> Result<NonEmpty<Self::Body<'d, Q>>, crate::Error> {
        owned::<Q, CLOSE, 1>(self, [params])
    }
}
