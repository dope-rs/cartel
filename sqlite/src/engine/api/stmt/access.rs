use crate::api::work;
use std::mem;
use work::guard::{self, call};

#[derive(Clone, Copy)]
pub(crate) enum Authority {
    Plain,
    Control,
    Commit,
}

pub(crate) trait Access {
    type Output<T>;

    const AUTHORIZATION: Authority;

    fn complete<T>(self, guard: &guard::Guard<'_, call::Call>, value: T) -> Self::Output<T>;
}

pub(crate) struct Plain;

pub(crate) struct Control<const RETRY: bool>(pub(super) ());

impl Access for Plain {
    type Output<T> = T;

    const AUTHORIZATION: Authority = Authority::Plain;

    fn complete<T>(self, _: &guard::Guard<'_, call::Call>, value: T) -> T {
        value
    }
}

impl<const RETRY: bool> Access for Control<RETRY> {
    type Output<T> = T;

    const AUTHORIZATION: Authority = if RETRY {
        Authority::Commit
    } else {
        Authority::Control
    };

    fn complete<T>(self, _: &guard::Guard<'_, call::Call>, value: T) -> T {
        value
    }
}

impl Access for work::Permit {
    type Output<T> = work::Count;

    const AUTHORIZATION: Authority = Authority::Control;

    fn complete<T>(self, guard: &guard::Guard<'_, call::Call>, _: T) -> work::Count {
        guard.work().depth.open(self)
    }
}

const _: () = {
    assert!(mem::size_of::<Plain>() == 0);
    assert!(mem::size_of::<Control<false>>() == 0);
    assert!(mem::size_of::<Control<true>>() == 0);
};
