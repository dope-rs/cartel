use crate::protocol::parser::{self, Kind, Span};
use std::mem;

pub(in crate::protocol::parser) mod tape;

#[derive(Clone, Copy)]
#[repr(u8)]
pub(in crate::protocol::parser) enum Tag {
    Nil,
    Ok,
    Status,
    Error,
    Integer,
    Bulk,
    Array,
    Boolean,
    Double,
    BigNumber,
    Verbatim,
    Map,
    Set,
    Attribute,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(in crate::protocol::parser) struct Node {
    tag: Tag,
    payload: u64,
}

impl Node {
    pub(in crate::protocol::parser) fn atom(tag: Tag, payload: u64) -> Self {
        Self { tag, payload }
    }

    pub(in crate::protocol::parser) fn group(tag: Tag, len: u32) -> Self {
        Self::atom(tag, u64::from(len))
    }

    pub(in crate::protocol::parser) const fn bulk(self) -> Option<Span> {
        match self.tag {
            Tag::Bulk => Some(Span(self.payload)),
            _ => None,
        }
    }

    pub(in crate::protocol::parser) const fn children(self) -> u32 {
        match self.tag {
            Tag::Array | Tag::Map | Tag::Set | Tag::Attribute => self.payload as u32,
            _ => 0,
        }
    }

    pub(in crate::protocol::parser) const fn payload(&self) -> u64 {
        self.payload
    }

    pub(in crate::protocol::parser) const fn tag(&self) -> Tag {
        self.tag
    }

    pub(in crate::protocol::parser) fn kind(self) -> Kind {
        self.event(())
    }

    pub(in crate::protocol::parser) fn event<B, A>(
        self,
        source: impl parser::Source<B, A>,
    ) -> Kind<B, A> {
        match self.tag {
            Tag::Nil => Kind::Nil,
            Tag::Ok => Kind::Ok,
            Tag::Status => Kind::Status(source.bytes(Span(self.payload))),
            Tag::Error => Kind::Error(source.bytes(Span(self.payload))),
            Tag::Integer => Kind::Integer(self.payload as i64),
            Tag::Bulk => Kind::Bulk(source.bytes(Span(self.payload))),
            Tag::Array => Kind::Array(source.group(self.payload as u32)),
            Tag::Boolean => Kind::Boolean(self.payload != 0),
            Tag::Double => Kind::Double(f64::from_bits(self.payload)),
            Tag::BigNumber => Kind::BigNumber(source.bytes(Span(self.payload))),
            Tag::Verbatim => Kind::Verbatim(source.bytes(Span(self.payload))),
            Tag::Map => Kind::Map(source.group(self.payload as u32)),
            Tag::Set => Kind::Set(source.group(self.payload as u32)),
            Tag::Attribute => Kind::Attribute(source.group(self.payload as u32)),
        }
    }
}

const _: [(); 16] = [(); mem::size_of::<Kind>()];
const _: [(); 16] = [(); mem::size_of::<Node>()];
