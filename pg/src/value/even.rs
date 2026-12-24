use crate::value;
use cartel_core::sql;
use o3::data::bytes::write;

pub struct Even<S>(pub S, pub usize);

impl<S: sql::Input> sql::Input for Even<S> {
    type Base = S::Base;
    type Null = S::Null;
}

impl<T: value::Param> value::Param for Even<&[T]> {
    const TYPE: u32 = <[T] as value::Param>::TYPE;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        let Self(items, wanted) = *self;
        if items.len() != wanted {
            return Err(value::Refused::Uneven {
                wanted,
                found: items.len(),
            });
        }
        items.write(out)
    }
}
