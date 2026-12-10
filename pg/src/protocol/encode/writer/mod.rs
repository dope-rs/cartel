use crate::protocol::{
    encode::{Error, Position, SYNC},
    messages, scram,
};
use cartel_core::frame;
use o3::buffer::write::{self, Sink as _};
use std::{fmt::NumBuffer, num::NonZero};

mod sealed;

fn write_parameter(out: &mut Writer<'_>, name: &str, value: &str) -> Result<(), Error> {
    out.write_slices([name.as_bytes(), &[0], value.as_bytes(), &[0]])
}

#[repr(transparent)]
#[doc(hidden)]
/// Writes into a slot within the port's PostgreSQL frame limit.
pub struct Writer<'a, const FITS: bool = false>(pub(crate) write::raw::Spare<'a>);

impl<const FITS: bool> write::Sink for Writer<'_, FITS> {
    type Error = Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Error> {
        if FITS {
            sealed::append(&mut self.0, [bytes], bytes.len());
            Ok(())
        } else {
            self.0.write_slice(bytes).map_err(Error::capacity)
        }
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Error> {
        if FITS {
            let len = slices.iter().map(|slice| slice.len()).sum();
            sealed::append(&mut self.0, slices, len);
            Ok(())
        } else {
            self.0.write_slices(slices).map_err(Error::capacity)
        }
    }
}

impl<'a> Writer<'a> {
    pub(crate) fn new(spare: write::raw::Spare<'a>) -> Self {
        Self(spare)
    }
}

impl<const FITS: bool> Writer<'_, FITS> {
    pub(crate) fn header(&mut self) -> Result<write::raw::Header<'_, 4>, Error> {
        if FITS {
            Ok(sealed::header(&mut self.0))
        } else {
            write::raw::Header::try_new(&mut self.0).map_err(Error::capacity)
        }
    }

    pub(in crate::protocol) fn write_words(&mut self, words: &[[u8; 4]]) -> Result<(), Error> {
        self.write_slice(words.as_flattened())
            .map_err(|error| match error {
                Error::Capacity { capacity, .. } => Error::Capacity {
                    required: NonZero::<usize>::MIN.saturating_add(3),
                    capacity: capacity % 4,
                },
                error => error,
            })
    }

    /// Adds the bytes reserved beside the body in the same slot.
    pub(crate) fn complete<const BASE: usize, T>(
        mut self,
        result: Result<T, Error>,
    ) -> Result<(T, [u8; 4]), Error> {
        match result {
            Ok(value) => {
                let length = (self.0.len() + BASE) as u32;
                write::Commit::commit(self.0);
                Ok((value, length.to_be_bytes()))
            }
            Err(error) => {
                frame::Sensitivity::Secret.clear(self.0.as_mut_slice());
                Err(error)
            }
        }
    }
}

impl Writer<'_> {
    pub(crate) fn quoted(&mut self, prefix: &[u8], name: &str, suffix: &[u8]) -> Result<(), Error> {
        self.write_slice(prefix)?;
        let mut parts = name.split('"');
        if let Some(first) = parts.next() {
            self.write_slice(first.as_bytes())?;
        }
        for part in parts {
            self.write_slices([b"\"\"", part.as_bytes()])?;
        }
        self.write_slice(suffix)
    }

    pub(crate) fn startup(&mut self, config: &crate::Config) -> Result<(), Error> {
        let mut head = self.header()?;
        let mut out = Writer::new(head.spare());
        let result = (|| {
            out.write_slice(&messages::Fe::STARTUP_PROTOCOL.to_be_bytes())?;
            write_parameter(&mut out, "user", &config.user)?;
            write_parameter(&mut out, "database", &config.database)?;
            write_parameter(&mut out, "application_name", "cartel-pg")?;
            write_parameter(&mut out, "client_encoding", "UTF8")?;
            if let Some(timeout) = config.statement_timeout {
                out.write_slices([b"statement_timeout", &[0]])?;
                out.write_u32(timeout.milliseconds())?;
                out.write_byte(0)?;
            }
            if let Some(schema) = config.search_path.as_deref() {
                out.write_slices([b"search_path", &[0]])?;
                out.quoted(b"\"", schema, b"\",public")?;
                out.write_byte(0)?;
            }
            out.write_byte(0)
        })();
        let (_, len) = out.complete::<4, _>(result)?;
        head.commit(len);
        Ok(())
    }

    pub(crate) fn write_u32(&mut self, value: u32) -> Result<(), Error> {
        let mut digits = NumBuffer::new();
        self.write_slice(value.format_into(&mut digits).as_bytes())
    }

    pub(crate) fn sasl_final(
        &mut self,
        derive: &scram::Deriving,
        keys: &scram::Keys,
    ) -> Result<scram::Signature, Error> {
        self.write_byte(messages::Fe::PASSWORD)?;
        let mut head = self.header()?;
        let mut out = Writer::new(head.spare());
        let result = derive.write_final(keys, &mut out);
        let (value, length) = out.complete::<4, _>(result)?;
        head.commit(length);
        Ok(value)
    }

    pub(crate) fn unnamed(&mut self) -> Result<write::raw::Header<'_, 4>, Error> {
        self.write_byte(messages::Fe::PARSE)?;
        let mut head = self.header()?;
        let mut body = head.spare();
        body.write_byte(0).map_err(Error::capacity)?;
        write::Commit::commit(body);
        Ok(head)
    }

    pub(crate) fn parsed(mut self, result: Result<(), Error>) -> Result<[u8; 4], Error> {
        let result = result.and_then(|()| self.write_slices([&[0], &0i16.to_be_bytes()]));
        Ok(self.complete::<5, _>(result)?.1)
    }
}

impl<const FITS: bool> Writer<'_, FITS> {
    pub(crate) fn sync(&mut self) -> Result<(), Error> {
        self.write_slices([&SYNC[..1], &SYNC[1..]])
    }
}

const _: () = assert!(size_of::<Writer<'_>>() == size_of::<write::raw::Spare<'_>>());
const _: () = assert!(size_of::<Writer<'_>>() <= size_of::<frame::Buffer>());
const _: () = assert!(size_of::<Position>() == size_of::<u64>());
