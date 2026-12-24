use crate::{
    conn::{home, sealed::program},
    row,
};
use std::marker;

pub struct Cursor<T> {
    run: Option<(home::Hand, program::Stand)>,
    is_read: bool,
    model: marker::PhantomData<fn() -> T>,
}

impl<T> Drop for Cursor<T> {
    fn drop(&mut self) {
        if let Some((mut link, stand)) = self.run.take() {
            link.put(stand.leave());
        }
    }
}

impl<T: row::Read> Cursor<T> {
    pub(super) const fn new(run: Option<(home::Hand, program::Stand)>) -> Self {
        Self {
            run,
            is_read: false,
            model: marker::PhantomData,
        }
    }

    pub(super) fn next(&mut self) -> Option<Result<T::View<'_>, crate::Error>> {
        use std::mem::replace;
        if replace(&mut self.is_read, true) {
            let more = self.run.as_mut()?.0.active.count().is_some();
            if let Some((mut link, last, code)) = program::Stand::next(&mut self.run, more) {
                return link.over(last, code).err().map(Err);
            }
        }
        let (link, stand) = self.run.as_mut()?;
        Some(
            stand
                .line(&link.active.room)
                .view::<T>()
                .map_err(Into::into),
        )
    }
}
