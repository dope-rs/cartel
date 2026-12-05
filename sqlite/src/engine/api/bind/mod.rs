use crate::sys::Binder;
mod atoms;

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

impl<H: atoms::Value, T: Bind> Bind for (H, T) {
    const COUNT: usize = T::COUNT + 1;

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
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

    fn bind(&self, binder: &mut Binder<'_>, index: i32) -> Result<(), crate::Error> {
        P::bind(*self, binder, index)
    }
}
