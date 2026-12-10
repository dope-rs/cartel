use crate::request::{
    self,
    encode::{Length, Target, Writer},
};

/// # Safety
/// Emission must write exactly the extent `length` added and may only fail at the sink.
pub(in crate::request) unsafe trait Part {
    fn length(&self, len: Length) -> Result<Length, request::Error>;
    fn emit<W: Target>(self, out: &mut Writer<W>) -> Result<(), W::Fault>;
}

// SAFETY: either boolean writes seven bytes.
unsafe impl Part for bool {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        len.add(7)
    }
    fn emit<W: Target>(self, out: &mut Writer<W>) -> Result<(), W::Fault> {
        out.extend(if self { b"$1\r\n1\r\n" } else { b"$1\r\n0\r\n" })
    }
}

// SAFETY: neither pass advances the length.
unsafe impl Part for () {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        Ok(len)
    }
    fn emit<W: Target>(self, _: &mut Writer<W>) -> Result<(), W::Fault> {
        Ok(())
    }
}
