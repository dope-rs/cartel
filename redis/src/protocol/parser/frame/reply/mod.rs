use crate::{
    client,
    protocol::parser::{
        self,
        frame::{self, Array, Bulk, Groups, ReplyNode, bytes, groups::fault::Fault, project, take},
        storage,
    },
    value::{
        self,
        list::{Scan, coords},
        reply, scalar,
    },
};
use cartel_core::reply::retain;
use std::{
    marker,
    mem::{self, MaybeUninit},
    ptr,
};

pub(super) mod raw;
mod tryfrom;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(pub(crate) ReplyNode<'s, 'arena, 'region>);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'region>> {
        self.0.get()
    }

    pub fn decode<R>(
        self,
    ) -> Result<R, reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>>
    where
        R: TryFrom<Self>,
        R::Error: Into<reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>>,
    {
        R::try_from(self).map_err(Into::into)
    }
}

const _: [(); 4 * mem::size_of::<usize>()] = [(); mem::size_of::<Reply<'_, '_, '_>>()];

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    fn pair(&self) -> Result<Pair<'_, 's, 'region>, Option<usize>> {
        match self.0.get() {
            value::Event::Array(array) => Pair::new(array).map_err(Some),
            value::Event::Nil => Err(Some(0)),
            _ => Err(None),
        }
    }

    fn pair_error(
        self,
        length: Option<usize>,
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        match length {
            Some(actual) => reply::Decode::ArrayLength {
                expected: 2,
                actual,
            }
            .into(),
            None => raw::actual(self, reply::Expectation::Array),
        }
    }

    fn failure(
        self,
        array: *const Array<'s, 'region>,
        error: Fault,
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        // SAFETY: each caller selected this same Array before reporting its child.
        let (Array { frame, nodes, .. }, keep) = unsafe { frame::raw::take(self.0, array) };
        let failure = error.into_reply(frame, keep);
        drop(nodes);
        failure
    }

    pub(super) fn reject(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        error: Fault,
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        // SAFETY: a positive child cursor produced this fault from the same Array.
        let (Array { frame, nodes, .. }, keep) =
            unsafe { frame::raw::take(self.0, array.assume_init().as_ptr()) };
        drop(nodes);
        error.into_reply(frame, keep)
    }
}

struct Pair<'a, 's, 'region>(&'a Array<'s, 'region>);

impl<'a, 's, 'region> Pair<'a, 's, 'region> {
    fn new(array: &'a Array<'s, 'region>) -> Result<Self, usize> {
        if array.len == 2 {
            Ok(Self(array))
        } else {
            Err(array.len())
        }
    }

    fn first(&self) -> parser::Node {
        // SAFETY: the complete two-child array owns this first key.
        let first = unsafe { self.0.nodes.cursor().next.assume_init() };
        self.0.nodes.read(first)
    }
}

fn coordinates(array: &Array<'_, '_>) -> Result<storage::Cursor<storage::Coordinate>, Fault> {
    let start = storage::Cursor {
        next: array.nodes.cursor().next,
        remaining: array.len,
        state: marker::PhantomData,
    };
    let mut cursor = start;
    while let Some(next) = cursor.pop() {
        let node = array.nodes.read(*next);
        *next = node.next();
        match node.kind() {
            parser::Kind::Nil => continue,
            parser::Kind::Array(2) => {}
            parser::Kind::Array(len) => {
                return Err(Fault::ArrayLength {
                    expected: 2,
                    actual: len as usize,
                });
            }
            actual => {
                return Err(Fault::expected(reply::Expectation::ArrayOrNil, actual));
            }
        }
        for _ in 0..2 {
            *next = array.number_next(*next)?;
        }
    }
    Ok(start)
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    fn discard(self) -> Result<(), value::Bytes<'arena, 'region>> {
        match self.0.get() {
            value::Event::Error(frame) => {
                // SAFETY: the selected Shared is this variant's entire owning payload.
                let field = ptr::from_ref(frame);
                Err(unsafe { raw::bytes(self, field) })
            }
            value::Event::Array(array) => {
                let mut cursor = array.nodes.cursor();
                while let Some(value) = array.nodes.event(&mut cursor) {
                    if let parser::Kind::Error(span) = value {
                        // SAFETY: the current error span belongs to this sole Array.
                        let field = ptr::from_ref(array);
                        let (array, keep) = unsafe { frame::raw::take(self.0, field) };
                        return Err(take(array, keep, span));
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub fn type_name(
        self,
    ) -> Result<
        value::Bytes<'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        let frame = match self.0.get() {
            value::Event::Bulk(frame) | value::Event::Status(frame) => frame,
            _ => {
                return Err(raw::actual(self, reply::Expectation::TypeName));
            }
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let field = ptr::from_ref(frame);
        Ok(unsafe { raw::bytes(self, field) })
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.0.get() {
            value::Event::Array(array) => array,
            value::Event::Nil => {
                // SAFETY: this selected variant has no owning payload.
                let keep = unsafe { wire.0.recycle() };
                return Ok(coords::Coordinates {
                    coordinates: storage::Tape::empty().region(storage::Cursor::empty()),
                    _values: keep.into_parts().1,
                });
            }
            _ => {
                return Err(raw::actual(wire, reply::Expectation::Array));
            }
        };
        let cursor = coordinates(array);
        let field = ptr::from_ref(array);
        // SAFETY: validation borrowed this entire array until the last child.
        let (Array { frame, nodes, .. }, keep) = unsafe { frame::raw::take(wire.0, field) };
        match cursor {
            Ok(cursor) => {
                drop(frame);
                Ok(Self {
                    coordinates: nodes.region(cursor),
                    _values: keep.into_parts().1,
                })
            }
            Err(fault) => {
                drop(nodes);
                Err(fault.into_reply(frame, keep))
            }
        }
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for (value::Bytes<'arena, 'region>, value::Bytes<'arena, 'region>)
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = match wire.pair() {
            Ok(pair) => pair,
            Err(length) => return Err(wire.pair_error(length)),
        };
        let member = pair.first();
        let array = pair.0;
        let selected = ptr::from_ref(array);
        let first = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Bulk, value))
                );
            }
        };
        let second = match array.nodes.read(member.next()).kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Bulk, value))
                );
            }
        };
        // SAFETY: validation selected this Array and all field loans have ended.
        let (Array { frame, nodes, .. }, keep) = unsafe { frame::raw::take(wire.0, selected) };
        let cloned = match frame.try_clone() {
            Ok(frame) => frame,
            Err(error) => {
                drop(frame);
                drop(nodes);
                drop(keep);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let (credit, _) = keep.into_parts();
        let retained = match credit.as_ref().map(retain::Bytes::try_clone).transpose() {
            Ok(credit) => credit,
            Err(error) => {
                drop(credit);
                drop(cloned);
                drop(frame);
                drop(nodes);
                return Err(crate::Error::ResponseRetain(error).into());
            }
        };
        let pair = (
            value::Bytes::new(project(frame, first), credit),
            value::Bytes::new(project(cloned, second), retained),
        );
        drop(nodes);
        Ok(pair)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let pair = match wire.pair() {
            Ok(pair) => pair,
            Err(length) => return Err(wire.pair_error(length)),
        };
        let member = pair.first();
        let array = pair.0;
        let selected = ptr::from_ref(array);
        let first = match array.number(member.kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(wire.failure(selected, error));
            }
        };
        let second = match array.number(array.nodes.read(member.next()).kind()) {
            Ok(value) => value,
            Err(error) => {
                return Err(wire.failure(selected, error));
            }
        };
        drop(wire);
        Ok(client::GeoCoord::new(first, second))
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for Scan<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.0.get() {
            value::Event::Array(array) => array,
            value::Event::Nil => {
                // SAFETY: the selected Nil variant has no owning payload.
                let keep = unsafe { wire.0.recycle() };
                drop(keep);
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual: 0,
                }
                .into());
            }
            _ => {
                return Err(raw::actual(wire, reply::Expectation::Array));
            }
        };
        let selected = ptr::from_ref(array);
        let member = match Pair::new(array) {
            Ok(pair) => pair.first(),
            Err(actual) => {
                // SAFETY: the rejected root still owns this complete array.
                let (array, keep) = unsafe { frame::raw::take(wire.0, selected) };
                drop(keep);
                drop(array);
                return Err(reply::Decode::ArrayLength {
                    expected: 2,
                    actual,
                }
                .into());
            }
        };
        let span = match member.kind() {
            parser::Kind::Bulk(span) => span,
            value => {
                return Err(wire.failure(
                    selected,
                    Fault::expected(reply::Expectation::ScanCursor, value),
                ));
            }
        };
        let cursor = match scalar::unsigned(bytes(array.frame.as_ref(), span)) {
            Ok(cursor) => cursor,
            Err(scalar::Error::Negative(value)) => {
                return Err(wire.failure(selected, Fault::NegativeCursor(value)));
            }
            Err(scalar::Error::Invalid(reason)) => {
                return Err(wire.failure(selected, Fault::Integer { span, reason }));
            }
        };
        let keys = array.nodes.read(member.next());
        let keys = match keys.kind() {
            parser::Kind::Array(len) => storage::Array {
                next: MaybeUninit::new(keys.next()),
                len,
            },
            parser::Kind::Nil => storage::Array {
                next: MaybeUninit::uninit(),
                len: 0,
            },
            value => {
                return Err(
                    wire.failure(selected, Fault::expected(reply::Expectation::Array, value))
                );
            }
        };
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        let keys = Groups::<1, Bulk<1>>::read(wire, selected, keys)?;
        Ok(Self { cursor, keys })
    }
}
