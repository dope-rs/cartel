use std::marker;

/// only this crate says of a type that it takes every value of its column
///
/// ```compile_fail,E0308
/// use pg::value::{Cause, Field, Value};
///
/// struct Even(i32);
///
/// impl Value for Even {
///     type View<'l> = i32;
///     const TYPES: &[u32] = &[23];
///     const SURE: Option<pg::value::Sure<Self>> = <i32 as Value>::SURE;
///     fn read(field: Field<'_>) -> Result<i32, Cause> {
///         match i32::read(field)? {
///             n if n % 2 == 0 => Ok(n),
///             n => Err(Cause::Size(n as usize)),
///         }
///     }
///     fn own(view: i32) -> Result<Self, Cause> {
///         Ok(Self(view))
///     }
/// }
/// ```
pub struct Sure<T>(marker::PhantomData<fn() -> T>);

impl<T> Sure<T> {
    pub(crate) const YES: Option<Self> = Some(Self(marker::PhantomData));
}
