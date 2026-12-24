use crate::{stmt, value};
use o3::data::bytes::write;

pub trait Args {
    const TYPES: stmt::Types;
    /// what `write` writes, when each of them has its size
    const SIZE: Option<usize>;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused>;
}

impl Args for () {
    const TYPES: stmt::Types = stmt::Types::End;
    const SIZE: Option<usize> = Some(0);
    fn write(&self, _: &mut write::Window<'_>) -> Result<(), value::Refused> {
        Ok(())
    }
}

impl<A: value::Param, T: Args> Args for (A, T) {
    const TYPES: stmt::Types = stmt::Types::Next(A::TYPE, &T::TYPES);
    const SIZE: Option<usize> = match (A::SIZE, T::SIZE) {
        (Some(one), Some(rest)) => Some(4 + one + rest),
        _ => None,
    };
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        self.0.write(out)?;
        self.1.write(out)
    }
}
