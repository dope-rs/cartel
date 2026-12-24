use crate::{
    conn::sealed::{pad, program},
    value,
};

/// the arguments of a query, one behind the other
pub trait Args {
    const COUNT: usize;
    /// whether SQLite holds bytes of one of them
    fn bind(
        &self,
        program: &mut program::Program,
        pad: &pad::Pad,
        at: i32,
    ) -> Result<bool, crate::Error>;
}

impl Args for () {
    const COUNT: usize = 0;
    fn bind(&self, _: &mut program::Program, _: &pad::Pad, _: i32) -> Result<bool, crate::Error> {
        Ok(false)
    }
}

impl<A: value::Param, T: Args> Args for (A, T) {
    const COUNT: usize = 1 + T::COUNT;
    fn bind(
        &self,
        program: &mut program::Program,
        pad: &pad::Pad,
        at: i32,
    ) -> Result<bool, crate::Error> {
        use crate::Slot;
        let bound = self.0.bind(Slot::new(program, pad, at))?;
        Ok(self.1.bind(program, pad, at + 1)? | bound.is_held())
    }
}
