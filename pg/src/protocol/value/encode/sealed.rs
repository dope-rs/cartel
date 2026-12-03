use crate::protocol::{encode, value::encode::Param};
use crate::schema::{self, TypedQuery};

pub trait Sealed {
    const COUNT: usize;

    fn write<Q: TypedQuery>(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error>;
}

pub(super) const fn count<A: Sealed>(expected: usize) -> Result<(), encode::Error> {
    if A::COUNT != expected {
        return Err(encode::Error::ParameterValueCount {
            expected,
            actual: A::COUNT,
        });
    }
    Ok(())
}

const fn parameter<Q: TypedQuery, P: Param + ?Sized>(index: usize) -> Result<(), encode::Error> {
    let expected = Q::PARAM_OIDS[index];
    if expected != P::OID {
        return Err(encode::Error::ParameterOid {
            index,
            expected,
            actual: P::OID,
        });
    }
    let expected = schema::format_at(Q::PARAM_FORMAT_CODES, index);
    if expected != P::FORMAT {
        return Err(encode::Error::ParameterEncoding {
            index,
            expected,
            actual: P::FORMAT,
        });
    }
    Ok(())
}

impl Sealed for () {
    const COUNT: usize = 0;

    fn write<Q: TypedQuery>(&self, _: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        Ok(())
    }
}

impl<P: Param + ?Sized, T: Sealed> Sealed for (&P, T) {
    const COUNT: usize = T::COUNT + 1;

    fn write<Q: TypedQuery>(&self, out: &mut encode::Writer<'_>) -> Result<(), encode::Error> {
        const {
            match parameter::<Q, P>(Q::PARAM_OIDS.len() - Self::COUNT) {
                Ok(value) => value,
                Err(_) => panic!("parameters"),
            }
        }
        self.0.payload(out)?;
        self.1.write::<Q>(out)
    }
}
