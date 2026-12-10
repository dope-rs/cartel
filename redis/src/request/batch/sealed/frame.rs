use std::mem::MaybeUninit;

use crate::{
    port::Pools,
    request::{
        self,
        batch::{Payload, Program, sensitivity},
        encode::{self, Checked, Exact, Length, Writer},
    },
};
use cartel_core::frame::Buffer;
use dope::manifold::network::conn::egress::NonEmpty;
use o3::buffer::{self, pool, write};

type Limit = pool::Limit<pool::Span, ()>;

pub struct Frame<'a, P: Payload, D, const TX: bool> {
    pub(in crate::request::batch) out: D,
    pub(in crate::request::batch) input: P,
    pub(in crate::request::batch) measured: P::Measured<'a>,
}

impl<'a, 'p, P: Program> Frame<'a, P, pool::Limit<&'p pool::Pool, ()>, true> {
    pub(crate) fn bind(
        input: P,
        scratch: &'a mut P::Scratch,
        pools: &'p Pools,
    ) -> Result<Self, request::Error> {
        let (len, measured) =
            input.measure(Length::known::<{ (*encode::EXEC).len() }>(), scratch)?;
        Ok(Self {
            out: pools.bind(len)?,
            input,
            measured,
        })
    }

    pub(crate) fn acquire(self) -> Option<Frame<'a, P, Limit, true>> {
        Some(Frame {
            out: self.out.acquire()?,
            input: self.input,
            measured: self.measured,
        })
    }
}

/// Payloads whose emission into the unchecked cursor cannot fail.
pub trait Raw:
    Payload
    + for<'a, 'x> Payload<write::raw::Cursor<'x>, Measured<'a> = <Self as Payload>::Measured<'a>>
{
}
impl<
    P: Payload
        + for<'a, 'x> Payload<write::raw::Cursor<'x>, Measured<'a> = <P as Payload>::Measured<'a>>,
> Raw for P
{
}

/// The sink a measured frame is encoded through.
pub trait Path<P> {
    type And<O>;
    fn encode<const TX: bool>(
        frame: Frame<'_, P, Limit, TX>,
    ) -> Result<NonEmpty<Buffer>, request::Error>
    where
        P: Payload;
}

impl<P> Path<P> for Checked {
    type And<O> = Checked;
    fn encode<const TX: bool>(
        frame: Frame<'_, P, Limit, TX>,
    ) -> Result<NonEmpty<Buffer>, request::Error>
    where
        P: Payload,
    {
        let mut writer = Writer::new(frame.out);
        let written = writer.emit::<TX, _>(frame.input, &frame.measured);
        writer.finish(sensitivity(P::SECRET), written)
    }
}

impl<P: Raw> Path<P> for Exact {
    type And<O> = O;
    fn encode<const TX: bool>(
        frame: Frame<'_, P, Limit, TX>,
    ) -> Result<NonEmpty<Buffer>, request::Error> {
        let Frame {
            out,
            input,
            measured,
        } = frame;
        let exact = Frame::<_, _, TX> {
            out: out.remaining(),
            input,
            measured,
        };
        // SAFETY: the frame admitted the measured extent of this same input and trailer.
        let (span, ()) = unsafe { write::raw::Cursor::initialize(out, exact) };
        encode::publish(Buffer::new(span, sensitivity(<P as Payload>::SECRET)))
    }
}

// SAFETY: only the exact path constructs this phase from its matching admission.
unsafe impl<P: Raw, const TX: bool> buffer::raw::Initializer for Frame<'_, P, usize, TX> {
    fn len(&self) -> usize {
        self.out
    }

    unsafe fn initialize(self, out: &mut [MaybeUninit<u8>]) {
        // SAFETY: this exclusive extent covers the exact input and its trailer.
        let mut writer = Writer {
            out: unsafe { write::raw::Cursor::new(out) },
        };
        let Ok(()) = writer.emit::<TX, _>(self.input, &self.measured);
    }
}
