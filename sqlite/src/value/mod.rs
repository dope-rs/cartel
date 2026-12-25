use o3::proof::range;
use std::fmt;

mod param;

pub use param::Param;

/// why a value of SQLite is none of the program, or the reverse
#[derive(Debug)]
pub enum Cause {
    Null,
    Nan,
    Range(i64),
    Large(u64),
    Wide(f64),
    Type {
        expected: crate::Class,
        actual: crate::Class,
    },
    Short,
    Left,
    Bytes(usize),
    Nul(usize),
    Text(usize),
    Memory,
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("use Option for a nullable column"),
            Self::Nan => f.write_str("SQLite keeps NaN as NULL, send Option for a missing number"),
            Self::Range(n) => write!(f, "integer {n} does not fit the requested type"),
            Self::Large(n) => write!(f, "integer {n} is more than SQLite keeps, {}", i64::MAX),
            Self::Wide(x) => write!(f, "real {x:e} does not fit the requested type"),
            Self::Type { expected, actual } => {
                write!(f, "expected SQLite {expected:?} but received {actual:?}")
            }
            Self::Short => f.write_str("SQLite row has too few columns"),
            Self::Left => f.write_str("SQLite row has unread columns"),
            Self::Bytes(n) => write!(
                f,
                "a SQLite column of {n} bytes exceeds what is left of Limits::bytes"
            ),
            Self::Nul(at) => write!(
                f,
                "remove NUL at byte {at}: `length` and `LIKE` end a text there, `=` and `||` go on, a blob holds any bytes"
            ),
            Self::Text(at) => write!(f, "invalid UTF-8 at byte {at} of a SQLite text"),
            Self::Memory => f.write_str("SQLite has no memory for a column"),
        }
    }
}

/// what a column may be read as, lent by the row or owned
#[diagnostic::on_unimplemented(
    message = "`{Self}` is no value of SQLite",
    note = "take a whole number, f64, bool, String, Vec<u8>, or implement sqlite::value::Value"
)]
pub trait Value: Sized {
    type View<'l>: Copy;
    const CLASS: crate::Class;
    fn read<'l>(field: crate::Field<'l>) -> Result<Self::View<'l>, Cause>;
    fn own(view: Self::View<'_>) -> Result<Self, Cause>;
}

impl Value for String {
    type View<'l> = &'l str;
    const CLASS: crate::Class = crate::Class::Text;
    fn read<'l>(field: crate::Field<'l>) -> Result<&'l str, Cause> {
        field.text()
    }
    fn own(view: &str) -> Result<Self, Cause> {
        Ok(view.to_owned())
    }
}

impl Value for Vec<u8> {
    type View<'l> = &'l [u8];
    const CLASS: crate::Class = crate::Class::Blob;
    fn read<'l>(field: crate::Field<'l>) -> Result<&'l [u8], Cause> {
        field.blob()
    }
    fn own(view: &[u8]) -> Result<Self, Cause> {
        Ok(view.to_vec())
    }
}

impl Value for bool {
    type View<'l> = Self;
    const CLASS: crate::Class = crate::Class::Integer;
    fn read(field: crate::Field<'_>) -> Result<Self, Cause> {
        Ok(field.integer()? != 0)
    }
    fn own(view: Self) -> Result<Self, Cause> {
        Ok(view)
    }
}

impl Value for f64 {
    type View<'l> = Self;
    const CLASS: crate::Class = crate::Class::Real;
    fn read(field: crate::Field<'_>) -> Result<Self, Cause> {
        field.real()
    }
    fn own(view: Self) -> Result<Self, Cause> {
        Ok(view)
    }
}

impl Value for f32 {
    type View<'l> = Self;
    const CLASS: crate::Class = crate::Class::Real;
    fn read(field: crate::Field<'_>) -> Result<Self, Cause> {
        let wide = field.real()?;
        let near = wide as Self;
        if near.is_finite() == wide.is_finite() && (near == 0.0) == (wide == 0.0) {
            Ok(near)
        } else {
            Err(Cause::Wide(wide))
        }
    }
    fn own(view: Self) -> Result<Self, Cause> {
        Ok(view)
    }
}

cartel_gen::each! {
    [i8, i16, i32, i64, isize, u8, u16, u32, u64, usize]
    impl Value for Each {
        type View<'l> = Self;
        const CLASS: crate::Class = crate::Class::Integer;
        fn read(field: crate::Field<'_>) -> Result<Self, Cause> {
            field.whole()
        }
        fn own(view: Self) -> Result<Self, Cause> {
            Ok(view)
        }
    }

    impl Param for Each {
        fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
            to.whole(*self as i128)
        }
    }

    impl<C: range::Clause> Value for range::Fitted<Each, C> {
        type View<'l> = Self;
        const CLASS: crate::Class = crate::Class::Integer;
        fn read(field: crate::Field<'_>) -> Result<Self, Cause> {
            let n = field.integer()?;
            Self::try_new(n).map_err(|_away| Cause::Range(n))
        }
        fn own(view: Self) -> Result<Self, Cause> {
            Ok(view)
        }
    }

    impl<C: range::Clause> Param for range::Fitted<Each, C> {
        fn bind(&self, to: crate::Slot<'_>) -> Result<crate::Bound, crate::Error> {
            self.get().bind(to)
        }
    }
}
