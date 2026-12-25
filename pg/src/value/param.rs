use crate::{value, wire};
use cartel_core::sql;
use o3::{
    data::bytes::{
        json,
        write::{self, Scribe as _},
    },
    proof::range,
    store,
};

pub trait Param: sql::Input {
    const TYPE: u32;
    const ARRAY: u32 = 0;
    /// the bytes of a value, when each has as many
    const SIZE: Option<usize> = None;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused>;
}

cartel_gen::each! {
    [
        bool, i16, i32, i64, f32, f64,
        crate::Date, crate::Time, crate::Timestamp, crate::Timestamptz, crate::Uuid,
    ]
    impl Param for Each {
        const TYPE: u32 = <Self as value::Fixed>::KIND.one;
        const ARRAY: u32 = <Self as value::Fixed>::KIND.many;
        const SIZE: Option<usize> = Some(size_of::<<Self as value::Fixed>::Bytes>());
        fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
            wire::sized(out, &value::Fixed::save(*self))
        }
    }
}

impl<T: Param + ?Sized> Param for &T {
    const TYPE: u32 = T::TYPE;
    const ARRAY: u32 = T::ARRAY;
    const SIZE: Option<usize> = T::SIZE;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        T::write(self, out)
    }
}

impl<T: Param> Param for Option<T> {
    const TYPE: u32 = T::TYPE;
    const ARRAY: u32 = T::ARRAY;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        match self {
            Some(item) => item.write(out),
            None => Ok(out.put([255; 4])?),
        }
    }
}

impl Param for str {
    const TYPE: u32 = value::Oid::TEXT.one;
    const ARRAY: u32 = value::Oid::TEXT.many;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use o3::data::bytes::text::Clean;
        wire::sized(
            out,
            Clean::read(self.as_bytes())
                .map_err(value::Refused::Nul)?
                .bytes(),
        )
    }
}

impl Param for String {
    const TYPE: u32 = <str as Param>::TYPE;
    const ARRAY: u32 = <str as Param>::ARRAY;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        self.as_str().write(out)
    }
}

impl Param for [u8] {
    const TYPE: u32 = value::Oid::BYTEA.one;
    const ARRAY: u32 = value::Oid::BYTEA.many;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        wire::sized(out, self)
    }
}

impl Param for Vec<u8> {
    const TYPE: u32 = <[u8] as Param>::TYPE;
    const ARRAY: u32 = <[u8] as Param>::ARRAY;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        wire::sized(out, self)
    }
}

impl<T: Param> Param for [T] {
    const TYPE: u32 = {
        assert!(T::ARRAY != 0);
        T::ARRAY
    };
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use cartel_core::sql::Presence;
        const {
            let _ = Self::TYPE;
        }
        let oid = T::TYPE.to_be_bytes();
        if self.is_empty() {
            return Ok(out.put((12i32.to_be_bytes(), ([0; 8], oid)))?);
        }
        let head = out.hold()?;
        let from = out.count();
        let one = 1i32.to_be_bytes();
        let nulls = const { i32::to_be_bytes(!T::Null::REQUIRED as i32) };
        out.put([one, nulls, oid, wire::length(self.len())?, one])?;
        for item in self {
            item.write(out)?;
        }
        *head = wire::length(out.count() - from)?;
        Ok(())
    }
}

impl<T: Param> Param for Vec<T> {
    const TYPE: u32 = <[T] as Param>::TYPE;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        self.as_slice().write(out)
    }
}

cartel_gen::each! {
    [i16, i32, i64]
    impl<C: range::Clause> Param for range::Fitted<Each, C> {
        const TYPE: u32 = <Each as Param>::TYPE;
        const ARRAY: u32 = <Each as Param>::ARRAY;
        const SIZE: Option<usize> = <Each as Param>::SIZE;
        fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
            self.get().write(out)
        }
    }
}

impl<C: range::Clause> Param for range::Fitted<u32, C> {
    const TYPE: u32 = <i64 as Param>::TYPE;
    const ARRAY: u32 = <i64 as Param>::ARRAY;
    const SIZE: Option<usize> = <i64 as Param>::SIZE;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        i64::from(self.get()).write(out)
    }
}

fn jsonb(out: &mut write::Window<'_>, bytes: &[u8]) -> Result<(), value::Refused> {
    Ok(out.put((wire::length(bytes.len() + 1)?, ([1], bytes)))?)
}

impl<B: AsRef<[u8]>> Param for json::Raw<B> {
    const TYPE: u32 = value::Oid::JSONB.one;
    const ARRAY: u32 = value::Oid::JSONB.many;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        jsonb(out, self.as_ref())
    }
}

impl<B: store::Steady> Param for json::Strings<B> {
    const TYPE: u32 = value::Oid::JSONB.one;
    const ARRAY: u32 = value::Oid::JSONB.many;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        jsonb(out, self.as_ref().as_bytes())
    }
}
