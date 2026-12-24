use cartel_core::sql;

/// nobody outside says what an answer is
pub trait Seal {}

impl<T> Seal for sql::All<T> {}
impl<T> Seal for sql::Stream<T> {}
impl<T> Seal for sql::One<T> {}
impl<T> Seal for sql::First<T> {}
impl<A> Seal for sql::Own<A> {}
impl<const COUNT: bool> Seal for sql::Done<COUNT> {}
impl Seal for sql::Count {}
