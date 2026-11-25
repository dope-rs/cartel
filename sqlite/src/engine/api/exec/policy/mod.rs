use std::convert;

mod collect;
pub(super) mod single;
mod visit;

pub(crate) trait Break<T> {
    fn complete(self) -> T;
}

impl<T> Break<T> for convert::Infallible {
    fn complete(self) -> T {
        match self {}
    }
}

impl Break<()> for () {
    fn complete(self) {}
}
