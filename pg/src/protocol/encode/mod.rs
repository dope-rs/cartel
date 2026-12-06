pub(crate) mod bind;
mod error;

pub use error::Error;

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
use std::{fmt::NumBuffer, num::NonZero};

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

pub(crate) const fn put<'a>(tail: &'a mut [u8], bytes: &[u8]) -> &'a mut [u8] {
    let (dest, rest) = tail.split_at_mut(bytes.len());
    dest.copy_from_slice(bytes);
    rest
}

pub(crate) const fn parse<'a>(
    out: &'a mut [u8],
    name: &str,
    sql: &str,
    mut oids: &[u32],
    length: i32,
) -> &'a mut [u8] {
    let mut tail = put(out, &[messages::Fe::PARSE]);
    tail = put(tail, &length.to_be_bytes());
    tail = put(tail, name.as_bytes());
    tail = put(tail, &[0]);
    tail = put(tail, sql.as_bytes());
    tail = put(tail, &[0]);
    tail = put(tail, &(oids.len() as i16).to_be_bytes());
    while let Some((&oid, rest)) = oids.split_first() {
        tail = put(tail, &oid.to_be_bytes());
        oids = rest;
    }
    tail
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
    pub(crate) fn quoted(&mut self, prefix: &[u8], name: &str, suffix: &[u8]) -> Result<(), Error> {
        self.write_slice(prefix)?;
        let mut parts = name.split('"');
        if let Some(first) = parts.next() {
            self.write_slice(first.as_bytes())?;
        }
        for part in parts {
            self.write_slice(b"\"\"")?;
            self.write_slice(part.as_bytes())?;
        }
        self.write_slice(suffix)
    }

    pub(in crate::protocol) fn write_words(&mut self, words: &[[u8; 4]]) -> Result<(), Error> {
        self.0.write_slice(words.as_flattened()).map_err(|error| {
            let (_, room) = error.into_parts();
            Error::Capacity {
                required: NonZero::<usize>::MIN.saturating_add(3),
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

    pub(crate) fn startup(&mut self, config: &crate::Config) -> Result<(), Error> {
        let mut edit = Edit::try_new(self.0.spare(), &[0; 4]).map_err(Error::capacity)?;
        let (prefix, spare) = edit.parts();
        let mut out = Writer(spare);
        let result = (|| {
            out.write_slice(&messages::Fe::STARTUP_PROTOCOL.to_be_bytes())?;
            write_cstr(&mut out, "user")?;
            write_cstr(&mut out, &config.user)?;
            write_cstr(&mut out, "database")?;
            write_cstr(&mut out, &config.database)?;
            write_cstr(&mut out, "application_name")?;
            write_cstr(&mut out, "cartel-pg")?;
            write_cstr(&mut out, "client_encoding")?;
            write_cstr(&mut out, "UTF8")?;
            if let Some(timeout) = config.statement_timeout {
                write_cstr(&mut out, "statement_timeout")?;
                out.write_u32(timeout.milliseconds())?;
                out.write_byte(0)?;
            }
            if let Some(schema) = config.search_path.as_deref() {
                write_cstr(&mut out, "search_path")?;
                out.quoted(b"\"", schema, b"\",public")?;
                out.write_byte(0)?;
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
        let mut digits = NumBuffer::new();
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

    pub(crate) fn sasl_final(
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
