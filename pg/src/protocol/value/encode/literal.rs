use crate::{
    api::{Wire, traits::Sealed},
    schema::TypedQuery,
};
use dope::manifold::network::conn::egress::NonEmpty;
use std::marker::PhantomData;

pub struct Literal<Q, const CLOSE: bool>(pub(super) PhantomData<fn() -> Q>);

impl<Q, const CLOSE: bool> Sealed for Literal<Q, CLOSE> {}

impl<'d, Q: TypedQuery, const CLOSE: bool> Wire<'d> for Literal<Q, CLOSE> {
    fn into_frame(self) -> NonEmpty<crate::RequestFrame<'d>> {
        const {
            match NonEmpty::try_slice(Q::BIND.wire::<CLOSE>()) {
                Ok(frame) => frame,
                Err(_) => panic!("bind"),
            }
        }
        .borrowed()
    }
}
