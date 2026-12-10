use crate::sys::Binder;
mod atoms;
pub use atoms::ToSql;

/// A parameter backed by immutable storage for the process lifetime.
#[repr(transparent)]
pub struct Static<T: ?Sized + 'static>(pub &'static T);

pub trait Bind: Sized {
    const COUNT: usize;

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error>;
}

impl Bind for () {
    const COUNT: usize = 0;

    fn bind(&self, _binder: &mut Binder<'_>, _index: i32) -> Result<(), crate::Error> {
        Ok(())
    }
}

impl<V: ToSql, const N: usize> Bind for [V; N] {
    const COUNT: usize = N;

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        for (offset, value) in self.iter().enumerate() {
            value.bind(binder, index + offset as i32)?;
        }
        Ok(())
    }
}

impl<H, T: Bind> Bind for (H, T)
where
    for<'a> &'a H: ToSql,
{
    const COUNT: usize = T::COUNT + 1;

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        ToSql::bind(&&self.0, binder, index)?;
        if T::COUNT == 0 {
            Ok(())
        } else {
            self.1.bind(binder, index + 1)
        }
    }
}

impl<P: Bind> Bind for &P {
    const COUNT: usize = P::COUNT;

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        P::bind(*self, binder, index)
    }
}
