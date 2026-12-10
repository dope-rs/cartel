use crate::{api::Wire, schema::TypedQuery};
use dope::manifold::network::conn::egress::NonEmpty;
use std::marker::PhantomData;

pub struct Literal<Q, const CLOSE: bool>(pub(super) PhantomData<fn() -> Q>);

impl<'d, Q: TypedQuery, const CLOSE: bool> Wire<'d> for Literal<Q, CLOSE> {
    type Body = &'d [u8];

    fn into_frame(self) -> NonEmpty<Self::Body> {
        const {
            match NonEmpty::try_slice(Q::BIND.wire::<CLOSE>()) {
                Ok(frame) => frame,
                Err(_) => panic!("bind"),
            }
        }
    }
}
