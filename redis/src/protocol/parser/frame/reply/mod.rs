use crate::{
    client,
    protocol::parser::{
        self,
        frame::{Array, Bulk, Groups, Stored, bytes, groups::fault::Fault, project, take},
        storage,
    },
    value::{
        self,
        list::{Scan, coords},
        reply, scalar,
    },
};
use cartel_core::reply::{retain, usage};
use o3::buffer::{resident, storage::Shared};
use std::{
    marker,
    mem::{self, MaybeUninit},
    ptr,
};

mod tryfrom;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(
    pub(crate)  retain::raw::Node<
        'arena,
        'region,
        Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
);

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
    pub(super) fn actual(
        self,
        expected: reply::Expectation,
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        let actual = match self.0.get() {
            value::Event::Nil => reply::Actual::Nil,
            value::Event::Ok => reply::Actual::Ok,
            value::Event::Integer(value) => reply::Actual::Integer(*value),
            value::Event::Status(frame) => {
                // SAFETY: this selected Shared is the entire owning payload.
                let field = ptr::from_ref(frame);
                let actual = reply::Actual::Status(unsafe { self.bytes(field) });
                return reply::Decode::Expected { expected, actual }.into();
            }
            value::Event::Bulk(frame) => {
                // SAFETY: this selected Shared is the entire owning payload.
                let field = ptr::from_ref(frame);
                let actual = reply::Actual::Bulk(unsafe { self.bytes(field) });
                return reply::Decode::Expected { expected, actual }.into();
            }
            value::Event::Error(frame) => {
                // SAFETY: this selected Shared is the entire owning payload.
                let field = ptr::from_ref(frame);
                return reply::Failure::Server(unsafe { self.bytes(field) });
            }
            value::Event::Array(array) => {
                // SAFETY: this original Array contains every owning field of the root.
                let Array { frame, nodes, len } = unsafe { ptr::read(array) };
                let keep = unsafe { self.0.recycle() };
                let (credit, _) = keep.into_parts();
                drop(frame);
                drop(nodes);
                let actual = reply::Actual::Array { len: len as usize };
                let failure = reply::Decode::Expected { expected, actual }.into();
                drop(credit);
                return failure;
            }
        };
        // SAFETY: only Nil, Ok, or Integer reach this point; no owning payload remains.
        let keep = unsafe { self.0.recycle() };
        let (credit, _) = keep.into_parts();
        let failure = reply::Decode::Expected { expected, actual }.into();
        drop(credit);
        failure
    }

    fn pair(&self) -> Result<&Array<'s, 'region>, Option<usize>> {
        match self.0.get() {
            value::Event::Array(array) if array.len == 2 => Ok(array),
            value::Event::Array(array) => Err(Some(array.len())),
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
            None => self.actual(reply::Expectation::Array),
        }
    }

    unsafe fn bytes(
        self,
        field: *const Shared<resident::State<'region>>,
    ) -> value::Bytes<'arena, 'region> {
        // SAFETY: field must be the current variant's complete, exclusively owned payload.
        let frame = unsafe { field.read() };
        let keep = unsafe { self.0.recycle() };
        value::Bytes::new(frame, keep.into_parts().0)
    }

    fn failure(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        error: Fault,
    ) -> reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>> {
        // SAFETY: each caller selected this same Array before reporting its child.
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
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
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
        drop(nodes);
        error.into_reply(frame, keep)
    }

    fn coordinates(
        self,
        array: MaybeUninit<ptr::NonNull<Array<'s, 'region>>>,
        start: storage::Array,
    ) -> Result<
        coords::Coordinates<'s, 'arena, 'region>,
        reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>,
    > {
        let mut cursor: storage::Cursor = storage::Cursor {
            next: start.next,
            remaining: start.len,
            state: marker::PhantomData,
        };
        while let Some(next) = cursor.pop() {
            // SAFETY: the original positive array cursor keeps this field live.
            let stored = unsafe { array.assume_init().as_ref() };
            let node = stored.nodes.read(*next);
            *next = node.next();
            match node.kind() {
                parser::Kind::Nil => continue,
                parser::Kind::Array(2) => {}
                parser::Kind::Array(len) => {
                    return Err(self.reject(
                        array,
                        Fault::ArrayLength {
                            expected: 2,
                            actual: len as usize,
                        },
                    ));
                }
                actual => {
                    return Err(self.reject(
                        array,
                        Fault::expected(reply::Expectation::ArrayOrNil, actual),
                    ));
                }
            }
            for _ in 0..2 {
                *next = match stored.number_next(*next) {
                    Ok(next) => next,
                    Err(fault) => return Err(self.reject(array, fault)),
                };
            }
        }
        let proof = storage::Cursor {
            next: start.next,
            remaining: start.len,
            state: marker::PhantomData,
        };
        // SAFETY: Nil returns at the caller; this address is the original Array.
        let Array { frame, nodes, .. } = unsafe { array.assume_init().as_ptr().read() };
        let keep = unsafe { self.0.recycle() };
        drop(frame);
        Ok(coords::Coordinates {
            coordinates: nodes.region(proof),
            _values: keep.into_parts().1,
        })
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    fn discard(self) -> Result<(), value::Bytes<'arena, 'region>> {
        match self.0.get() {
            value::Event::Error(frame) => {
                // SAFETY: the selected Shared is this variant's entire owning payload.
                let field = ptr::from_ref(frame);
                Err(unsafe { self.bytes(field) })
            }
            value::Event::Array(array) => {
                let mut cursor = array.nodes.cursor();
                while let Some(value) = array.nodes.event(&mut cursor) {
                    if let parser::Kind::Error(span) = value {
                        // SAFETY: the current error span belongs to this sole Array.
                        let array = unsafe { ptr::read(array) };
                        let keep = unsafe { self.0.recycle() };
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
                return Err(self.actual(reply::Expectation::TypeName));
            }
        };
        // SAFETY: the selected Shared is this variant's entire owning payload.
        let field = ptr::from_ref(frame);
        Ok(unsafe { self.bytes(field) })
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for coords::Coordinates<'s, 'arena, 'region>
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;
    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (array, start) = match wire.0.get() {
            value::Event::Array(array) => (
                MaybeUninit::new(ptr::NonNull::from(array)),
                storage::Array {
                    next: array.nodes.cursor().next,
                    len: array.len,
                },
            ),
            value::Event::Nil => {
                // SAFETY: this selected variant has no owning payload.
                let keep = unsafe { wire.0.recycle() };
                return Ok(coords::Coordinates {
                    coordinates: storage::Tape::empty().region(storage::Cursor::empty()),
                    _values: keep.into_parts().1,
                });
            }
            _ => {
                return Err(wire.actual(reply::Expectation::Array));
            }
        };
        wire.coordinates(array, start)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for (value::Bytes<'arena, 'region>, value::Bytes<'arena, 'region>)
{
    type Error = reply::Failure<crate::Error<'region, ID>, value::Bytes<'arena, 'region>>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let array = match wire.pair() {
            Ok(array) => array,
            Err(length) => return Err(wire.pair_error(length)),
        };
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the original complete array has two children.
        let first = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first);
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
        let Array { frame, nodes, .. } = unsafe { selected.assume_init().as_ptr().read() };
        let keep = unsafe { wire.0.recycle() };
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
        let array = match wire.pair() {
            Ok(array) => array,
            Err(length) => return Err(wire.pair_error(length)),
        };
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the same parsed array's declared positive length includes this key.
        let first = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first);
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
                return Err(wire.actual(reply::Expectation::Array));
            }
        };
        if array.len != 2 {
            let actual = array.len as usize;
            // SAFETY: this original Array is the whole owning payload.
            let array = unsafe { ptr::read(array) };
            let keep = unsafe { wire.0.recycle() };
            drop(keep);
            drop(array);
            return Err(reply::Decode::ArrayLength {
                expected: 2,
                actual,
            }
            .into());
        }
        let selected = MaybeUninit::new(ptr::NonNull::from(array));
        // SAFETY: the complete root has two children in this original node.
        let first = unsafe { array.nodes.cursor().next.assume_init() };
        let member = array.nodes.read(first);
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
        let keys = Groups::<1, Bulk<1>>::read(wire, selected, keys)?;
        Ok(Self { cursor, keys })
    }
}
