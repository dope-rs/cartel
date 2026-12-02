pub(crate) mod bind;
mod error;

pub use error::Error;

#[doc(hidden)]
pub const fn format_codes<const PARAMETERS: bool>(values: &'static [u16]) -> &'static [u16] {
    let [first, ..] = values else {
        return if PARAMETERS { &[] } else { &[1] };
    };
    let mut index = 1;
    while index < values.len() {
        if values[index] != *first {
            return values;
        }
        index += 1;
    }
    match *first {
        1 => &[1],
        0 if PARAMETERS => &[],
        _ => values,
    }
}

#[doc(hidden)]
pub const fn result_formats<R: crate::schema::Row, const N: usize>() -> &'static [u16] {
    use crate::schema::desc::Validate as _;
    // Query admission reports a custom declaration with too many or too few fields.
    const {
        format_codes::<false>(
            &const {
                let mut codes = [1; N];
                crate::schema::Description::<R>::FORMATS.write(&mut codes, 0);
                codes
            },
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scope {
    Frame,
    Preparation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Position {
    pub group: u32,
    pub query: u32,
}

use cartel_core::frame;
use o3::buffer::write::{self, Sink as _, SpareExt as _, edit::Edit};

use crate::protocol::{messages, scram};

pub(crate) const SYNC: &[u8; 5] = &[messages::Fe::SYNC, 0, 0, 0, 4];
const EXECUTE: &[u8; 10] = &[messages::Fe::EXECUTE, 0, 0, 0, 9, 0, 0, 0, 0, 0];
pub(crate) const COPY_DONE_SYNC: &[u8; 10] = &[
    messages::Fe::COPY_DONE,
    0,
    0,
    0,
    4,
    SYNC[0],
    SYNC[1],
    SYNC[2],
    SYNC[3],
    SYNC[4],
];

pub(crate) const fn put(out: &mut &mut [u8], bytes: &[u8]) {
    let (dest, rest) = std::mem::replace(out, &mut []).split_at_mut(bytes.len());
    dest.copy_from_slice(bytes);
    *out = rest;
}

pub(crate) const fn wire_length(value: usize) -> Result<i32, Error> {
    const MAXIMUM: usize = i32::MAX as usize;
    if value > MAXIMUM {
        Err(Error::FrameLength { actual: value })
    } else {
        Ok(value as i32)
    }
}

fn write_cstr(out: &mut Writer<'_>, value: &str) -> Result<(), Error> {
    out.write_slices([value.as_bytes(), &[0]])
}

fn write_search_path(out: &mut Writer<'_>, schema: &str) -> Result<(), Error> {
    out.write_byte(b'"')?;
    let mut parts = schema.split('"');
    if let Some(first) = parts.next() {
        out.write_slice(first.as_bytes())?;
    }
    for part in parts.by_ref() {
        out.write_slice(b"\"\"")?;
        out.write_slice(part.as_bytes())?;
    }
    out.write_slice(b"\",public")?;
    out.write_byte(0)
}

#[repr(transparent)]
#[doc(hidden)]
pub struct Writer<'a>(pub(crate) write::raw::Spare<'a>);

impl write::Sink for Writer<'_> {
    type Error = Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.0.write_slice(bytes).map_err(Error::capacity)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Error> {
        self.0.write_slices(slices).map_err(Error::capacity)
    }
}

impl Writer<'_> {
    #[inline]
    pub(in crate::protocol) fn write_words(&mut self, words: &[[u8; 4]]) -> Result<(), Error> {
        self.0.write_slice(words.as_flattened()).map_err(|error| {
            let (_, room) = error.into_parts();
            Error::Capacity {
                required: std::num::NonZero::<usize>::MIN.saturating_add(3),
                capacity: room % 4,
            }
        })
    }

    pub(crate) fn complete<const BASE: usize, T>(
        mut self,
        prefix: &mut [u8; 4],
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        let result = result.and_then(|value| Ok((value, wire_length(self.0.len() + BASE)?)));
        match result {
            Ok((value, length)) => {
                write::Commit::commit(self.0);
                *prefix = length.to_be_bytes();
                Ok(value)
            }
            Err(error) => {
                frame::Sensitivity::Secret.clear(self.0.as_mut_slice());
                Err(error)
            }
        }
    }

    pub(crate) fn startup(
        &mut self,
        user: &str,
        database: &str,
        app: &str,
        schema: Option<&str>,
        timeout: u32,
    ) -> Result<(), Error> {
        let mut edit = Edit::try_new(self.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut out = Writer(spare);
        let result = (|| {
            out.write_slice(&messages::Fe::STARTUP_PROTOCOL.to_be_bytes())?;
            write_cstr(&mut out, "user")?;
            write_cstr(&mut out, user)?;
            write_cstr(&mut out, "database")?;
            write_cstr(&mut out, database)?;
            write_cstr(&mut out, "application_name")?;
            write_cstr(&mut out, app)?;
            write_cstr(&mut out, "client_encoding")?;
            write_cstr(&mut out, "UTF8")?;
            if timeout > 0 {
                write_cstr(&mut out, "statement_timeout")?;
                out.write_u32(timeout)?;
                out.write_byte(0)?;
            }
            if let Some(schema) = schema {
                write_cstr(&mut out, "search_path")?;
                write_search_path(&mut out, schema)?;
            }
            out.write_byte(0)
        })();
        out.complete::<4, _>(prefix, result)?;
        edit.commit();
        Ok(())
    }

    pub(crate) fn sync(&mut self) -> Result<(), Error> {
        self.write_slices([&SYNC[..1], &SYNC[1..]])
    }

    pub(crate) fn write_u32(&mut self, value: u32) -> Result<(), Error> {
        let mut digits = core::fmt::NumBuffer::new();
        self.write_slice(value.format_into(&mut digits).as_bytes())
    }

    pub(crate) fn copy_data(&mut self, data: &[u8]) -> Result<(), Error> {
        let length = data.len() + 4;
        self.write_byte(messages::Fe::COPY_DATA)?;
        self.write_slice(&wire_length(length)?.to_be_bytes())?;
        self.write_slice(data)
    }

    pub(crate) fn copy_done(&mut self) -> Result<(), Error> {
        self.write_slices([&COPY_DONE_SYNC[..1], &COPY_DONE_SYNC[1..5]])
    }

    pub(in crate::protocol) fn sasl_first<const N: usize>(
        &mut self,
        name: &str,
        nonce: &[u8; N],
    ) -> Result<(), Error> {
        self.write_byte(messages::Fe::PASSWORD)?;
        let mut edit = Edit::try_new(self.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut out = Writer(spare);
        let result = (|| {
            write_cstr(&mut out, name)?;
            let mut body = Edit::try_new(out.0.spare(), &[0; 4]).map_err(Error::capacity)?;
            let (length, spare) = body.parts();
            let mut payload = Writer(spare);
            let result = match payload.write_slice(b"n,,n=,r=") {
                Ok(()) => payload.write_slice(nonce),
                Err(error) => Err(error),
            };
            payload.complete::<0, _>(length, result)?;
            body.commit();
            Ok(())
        })();
        out.complete::<4, _>(prefix, result)?;
        edit.commit();
        Ok(())
    }

    pub(in crate::protocol) fn sasl_final(
        &mut self,
        derive: &scram::Deriving,
        keys: &scram::Keys,
    ) -> Result<scram::Signature, Error> {
        self.write_byte(messages::Fe::PASSWORD)?;
        let mut edit = Edit::try_new(self.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut out = Writer(spare);
        let result = derive.write_final(keys, &mut out);
        let value = out.complete::<4, _>(prefix, result)?;
        edit.commit();
        Ok(value)
    }

    pub(crate) fn unnamed(&mut self) -> Result<Edit<'_, 4>, Error> {
        self.write_byte(messages::Fe::PARSE)?;
        let mut edit = Edit::try_new(self.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        edit.write_byte(0).map_err(Error::capacity)?;
        Ok(edit)
    }

    pub(crate) fn parsed(
        mut self,
        prefix: &mut [u8; 4],
        result: Result<(), Error>,
    ) -> Result<(), Error> {
        let result = match result {
            Ok(()) => match self.write_byte(0) {
                Ok(()) => self.write_slice(&0i16.to_be_bytes()),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        self.complete::<5, _>(prefix, result)
    }
}

const _: () = assert!(size_of::<Writer<'_>>() == size_of::<write::raw::Spare<'_>>());
const _: () = assert!(size_of::<Writer<'_>>() <= size_of::<frame::Buffer>());
const _: () = assert!(size_of::<Position>() == size_of::<u64>());
