use crate::{api::stmt, catalogs};
use std::{marker, result};

mod atoms;

/// A parameter backed by immutable storage for the process lifetime.
#[repr(transparent)]
pub struct Static<T: ?Sized + 'static>(pub &'static T);

pub trait Bind: Sized {
    const COUNT: usize;

    fn bind(&self, binder: &mut stmt::Binder<'_>, index: i32) -> result::Result<(), crate::Error>;
}

impl Bind for () {
    const COUNT: usize = 0;

    fn bind(
        &self,
        _binder: &mut stmt::Binder<'_>,
        _index: i32,
    ) -> result::Result<(), crate::Error> {
        Ok(())
    }
}

impl<H: atoms::Value, T: Bind> Bind for (H, T) {
    const COUNT: usize = T::COUNT + 1;

    fn bind(&self, binder: &mut stmt::Binder<'_>, index: i32) -> result::Result<(), crate::Error> {
        self.0.bind(binder, index)?;
        if T::COUNT == 0 {
            Ok(())
        } else {
            self.1.bind(binder, index + 1)
        }
    }
}

impl<P: Bind> Bind for &P {
    const COUNT: usize = P::COUNT;

    fn bind(&self, binder: &mut stmt::Binder<'_>, index: i32) -> result::Result<(), crate::Error> {
        P::bind(*self, binder, index)
    }
}

pub(crate) struct Direct<P, R>(marker::PhantomData<(P, R)>);

impl<I: catalogs::Catalog, P: Bind, R, const SLOT: usize> super::Query<I, SLOT> for Direct<P, R> {
    type Params<'p> = P;
    type Row = R;

    fn bind<'bind, 'p>(
        params: &'bind Self::Params<'p>,
    ) -> impl Bind + use<'bind, 'p, I, P, R, SLOT> {
        params
    }
}
