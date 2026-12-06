use crate::request::{
    self,
    encode::{Length, Writer},
};

pub(in crate::request) trait Part {
    fn length(&self, len: Length) -> Result<Length, request::Error>;
    fn emit(&self, out: &mut Writer) -> Result<(), request::Error>;
}

impl<T: AsRef<[u8]> + ?Sized> Part for &T {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        len.bulk((*self).as_ref().len())
    }
    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        out.bytes((*self).as_ref())
    }
}

impl Part for bool {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        len.add(7)
    }
    fn emit(&self, out: &mut Writer) -> Result<(), request::Error> {
        out.extend(if *self {
            b"$1\r\n1\r\n"
        } else {
            b"$1\r\n0\r\n"
        })
    }
}

impl Part for () {
    fn length(&self, len: Length) -> Result<Length, request::Error> {
        Ok(len)
    }
    fn emit(&self, _: &mut Writer) -> Result<(), request::Error> {
        Ok(())
    }
}
