use dope::net::link::egress::data;
use o3::{
    buffer::pool::{self, owners, state},
    mem,
};
use std::{
    marker::PhantomData,
    mem::{align_of, size_of},
};
use zeroize::Zeroize as _;

pub struct Policy<S = state::Uninit>(Sensitivity, PhantomData<S>);

impl<S: state::State> mem::Return for Policy<S> {
    type Item = pool::Span<owners::Plain, pool::Owned, S>;

    fn return_item(self, mut data: Self::Item) {
        self.0.clear(data.as_mut_slice());
    }
}

#[derive(Clone, Copy)]
pub enum Sensitivity {
    Plain,
    Secret,
}

impl Sensitivity {
    pub const fn policy<S>(self) -> Policy<S> {
        Policy(self, PhantomData)
    }

    pub fn clear(&self, bytes: &mut [u8]) {
        if matches!(self, Self::Secret) {
            bytes.zeroize();
        }
    }
}

const _: () = {
    assert!(size_of::<data::Frame<Policy>>() == size_of::<pool::Span>() + size_of::<usize>());
    assert!(align_of::<data::Frame<Policy>>() == align_of::<pool::Span>());
};
