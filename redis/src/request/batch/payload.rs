use crate::request::{
    self,
    batch::Part,
    encode::{Length, Writer},
};

pub trait Payload {
    type Scratch;
    const SCRATCH: Self::Scratch;
    type Measured<'a>;
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error>;
    fn write(self, out: &mut Writer, measured: Self::Measured<'_>) -> Result<(), request::Error>;
}

impl<T: Part> Payload for T {
    type Scratch = ();
    const SCRATCH: Self::Scratch = ();
    type Measured<'a> = ();
    fn measure(&self, len: Length, _: &mut ()) -> Result<(Length, ()), request::Error> {
        Ok((self.length(len)?, ()))
    }
    fn write(self, out: &mut Writer, (): ()) -> Result<(), request::Error> {
        self.emit(out)
    }
}

impl<A: Payload> Payload for Option<A>
where
    for<'a> A::Measured<'a>: Default,
{
    type Scratch = A::Scratch;
    const SCRATCH: Self::Scratch = A::SCRATCH;
    type Measured<'a> = A::Measured<'a>;
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        match self {
            Some(value) => value.measure(len, scratch),
            None => Ok((len, Default::default())),
        }
    }
    fn write(self, out: &mut Writer, measured: Self::Measured<'_>) -> Result<(), request::Error> {
        if let Some(value) = self {
            value.write(out, measured)?;
        }
        Ok(())
    }
}

impl<H: Payload, T: Payload> Payload for (H, T) {
    type Scratch = (H::Scratch, T::Scratch);
    const SCRATCH: Self::Scratch = (H::SCRATCH, T::SCRATCH);
    type Measured<'a> = (H::Measured<'a>, T::Measured<'a>);
    fn measure<'a>(
        &self,
        len: Length,
        scratch: &'a mut Self::Scratch,
    ) -> Result<(Length, Self::Measured<'a>), request::Error> {
        let (len, head) = self.0.measure(len, &mut scratch.0)?;
        let (len, tail) = self.1.measure(len, &mut scratch.1)?;
        Ok((len, (head, tail)))
    }
    fn write(
        self,
        out: &mut Writer,
        (head, tail): Self::Measured<'_>,
    ) -> Result<(), request::Error> {
        self.0.write(out, head)?;
        self.1.write(out, tail)
    }
}
