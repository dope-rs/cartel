use crate::{row, value, wire};
use cartel_core::sql;
use o3::data::bytes::write;
use std::marker;

pub(crate) struct Frame<Q>(marker::PhantomData<Q>);

/// each column binary or text, then Execute; blank when `N` holds fewer
const fn tail<const N: usize>(columns: &sql::Column<row::Leaf>) -> write::Fixed<N> {
    if 2 + 2 * columns.count() + wire::EXECUTE.len() > N {
        return write::Fixed::BLANK;
    }
    row::Leaf::codes(columns).and(wire::EXECUTE)
}

impl<Q: for<'a> cartel_core::Query<Params<'a>: crate::Args, Answer: crate::Answer>> Frame<Q> {
    const COLUMNS: sql::Column<row::Leaf> = <Q::Answer as crate::Answer>::COLUMNS;
    /// what follows the length: no portal, the name, all parameters binary, how many there are
    pub(super) const HEAD: &'static [u8] = const {
        use crate::Stmt;
        let stmt = Stmt::of::<Q>();
        let args = (stmt.types.count() as i16).to_be_bytes();
        let head = write::Fixed::<80>::new(b"\0").and(stmt.name.as_bytes());
        &head.and(b"\0\0\x01\0\x01").and(&args)
    }
    .as_bytes();
    pub(super) const TAIL: &'static [u8] = match Self::COLUMNS.count() {
        0..=7 => const { &tail::<32>(&Self::COLUMNS) }.as_bytes(),
        8..=127 => const { &tail::<272>(&Self::COLUMNS) }.as_bytes(),
        _ => const { &tail::<3344>(&Self::COLUMNS) }.as_bytes(),
    };

    pub(crate) fn bind(
        params: &Q::Params<'_>,
        out: &mut write::Window<'_>,
    ) -> Result<(), value::Refused> {
        const LENGTH: usize = 5;
        let size = const {
            match <Q::Params<'_> as crate::Args>::SIZE {
                Some(size) => Some(LENGTH + Self::HEAD.len() + size + Self::TAIL.len()),
                None => None,
            }
        };
        match size {
            Some(size) => Self::fill(params, &mut write::Window::new(out.room(size)?)),
            None => Self::fill(params, out),
        }
    }

    fn fill(params: &Q::Params<'_>, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use crate::{Args as _, wire::length};
        use o3::data::bytes::write::Scribe as _;
        let head = out.hold()?;
        let from = out.count();
        out.put(const { Self::HEAD })?;
        params.write(out)?;
        out.put(const { Self::TAIL })?;
        let [a, b, c, d] = length(out.count() - from + 4 - wire::EXECUTE.len())?;
        *head = [b'B', a, b, c, d];
        Ok(())
    }
}
