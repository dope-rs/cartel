use crate::{
    Bytes, ReplyFailure,
    protocol::parser::{
        Key, Occupied, Span, Tape,
        frame::{self, Array, ArrayNode, Maybe, Reply, groups::fault::Fault},
        storage::sealed::Tag,
    },
    value::{
        list,
        reply::{Expectation, Failure, Output},
    },
};
use o3::buffer;
use std::{num::NonZero, ops, ptr::NonNull};

pub(in crate::protocol::parser::frame) struct Input<'s, 'a, 'd, F> {
    nodes: Tape<'s>,
    next: Key<Occupied>,
    frame: Bytes<'a, 'd>,
    original: Option<Original<F>>,
}

struct Original<F> {
    slot: NonNull<F>,
    start: u32,
    len: NonZero<u32>,
}

impl<'a, 'd, F: Output<Bytes<'a, 'd>> + Default> Input<'_, 'a, 'd, F> {
    fn bulks<const N: usize, C>(&mut self) -> Result<[Span; N], Failure<C, Bytes<'a, 'd>>> {
        self.nodes.try_bulks(&mut self.next).map_err(|node| {
            Fault::Expected(Expectation::Bulk, node.into()).project(&mut self.frame)
        })
    }

    fn retain(&mut self, slot: NonNull<F>, span: Span) -> Result<F, list::Error> {
        let Some(range) = span.nonempty() else {
            return Ok(F::from(Bytes::default()));
        };
        if self.original.is_none() {
            let (start, len) = range;
            self.original = Some(Original { slot, start, len });
            return Ok(F::default());
        }
        Ok(F::from(
            frame::raw::share(&self.frame, range).map_err(list::Error::Retain)?,
        ))
    }
}

pub(in crate::protocol::parser::frame) trait Items<'a, 'd: 'a, T> {
    type Field: Output<Bytes<'a, 'd>> + Default;
    type Error: From<list::Error>;
    const WIDTH: usize = 1;
    fn read(input: &mut Input<'_, 'a, 'd, Self::Field>, slot: NonNull<T>)
    -> Result<T, Self::Error>;
}

impl<'a, 'd> Items<'a, 'd, Option<Bytes<'a, 'd>>> for Maybe {
    type Field = Option<Bytes<'a, 'd>>;
    type Error = list::Error;
    fn read(
        input: &mut Input<'_, 'a, 'd, Self::Field>,
        slot: NonNull<Self::Field>,
    ) -> Result<Self::Field, Self::Error> {
        match input.nodes.advance(&mut input.next).bulk() {
            Some(span) => input.retain(slot, span),
            None => Ok(None),
        }
    }
}

impl<'a, 'd, const ID: u8, T: Output<Bytes<'a, 'd>> + Default> Items<'a, 'd, T>
    for Reply<'_, 'a, 'd, ID>
{
    type Field = T;
    type Error = ReplyFailure<'a, 'd, ID>;
    fn read(input: &mut Input<'_, 'a, 'd, T>, slot: NonNull<T>) -> Result<T, Self::Error> {
        let node = input.nodes.advance(&mut input.next);
        match node.tag() {
            Tag::Bulk => Ok(input.retain(slot, Span(node.payload()))?),
            Tag::Nil if let Some(nil) = T::NIL => Ok(nil),
            _ => Err(Fault::Expected(T::EXPECTED, node.into()).project(&mut input.frame)),
        }
    }
}

fn fields<A, B>(slot: NonNull<(A, B)>) -> (NonNull<A>, NonNull<B>) {
    let tuple = slot.as_ptr();
    // SAFETY: both fields have their final addresses in the tuple allocated by collect.
    unsafe {
        (
            NonNull::new_unchecked(&raw mut (*tuple).0),
            NonNull::new_unchecked(&raw mut (*tuple).1),
        )
    }
}

impl<'a, 'd, const ID: u8> Items<'a, 'd, (Bytes<'a, 'd>, Bytes<'a, 'd>)> for Reply<'_, 'a, 'd, ID> {
    type Field = Bytes<'a, 'd>;
    type Error = ReplyFailure<'a, 'd, ID>;
    const WIDTH: usize = 2;
    fn read(
        input: &mut Input<'_, 'a, 'd, Self::Field>,
        slot: NonNull<(Self::Field, Self::Field)>,
    ) -> Result<(Self::Field, Self::Field), Self::Error> {
        let (first, second) = fields(slot);
        let [a, b] = input.bulks()?;
        Ok((input.retain(first, a)?, input.retain(second, b)?))
    }
}

impl<'a, 'd, const ID: u8> Items<'a, 'd, (Bytes<'a, 'd>, f64)> for Reply<'_, 'a, 'd, ID> {
    type Field = Bytes<'a, 'd>;
    type Error = ReplyFailure<'a, 'd, ID>;
    const WIDTH: usize = 2;
    fn read(
        input: &mut Input<'_, 'a, 'd, Self::Field>,
        slot: NonNull<(Self::Field, f64)>,
    ) -> Result<(Self::Field, f64), Self::Error> {
        let (first, _second) = fields(slot);
        let [member] = input.bulks()?;
        let score = frame::number(input.nodes.advance(&mut input.next), &input.frame)
            .map_err(|error| error.project(&mut input.frame))?;
        Ok((input.retain(first, member)?, score))
    }
}

pub(in crate::protocol::parser::frame) fn collect<'a, 'd, S: Items<'a, 'd, T>, T>(
    batch: ArrayNode<'_, 'a, 'd>,
    next: Key<Occupied>,
    len: usize,
) -> Result<Vec<T>, S::Error> {
    use o3::alloc::array::raw::{Block, Fill};
    let output = Block::try_new(len, ()).map_err(list::Error::Allocation)?;
    let (Array { frame, nodes, .. }, keep) = batch.into_parts();
    let (credit, _values) = keep.into_parts();
    let mut input = Input {
        nodes,
        next,
        frame: Bytes::new(frame, credit),
        original: None,
    };
    let mut fill = Fill::new(output);
    let output = loop {
        fill = match fill.next() {
            ops::ControlFlow::Continue(mut vacant) => {
                let value = S::read(&mut input, vacant.as_mut_ptr())?;
                vacant.insert(value)
            }
            ops::ControlFlow::Break(block) => break block,
        };
    };
    if let Some(Original { slot, start, len }) = input.original {
        // SAFETY: the selected field holds its resource-free default in the completed block.
        // Its parsed range and original frame were reserved together.
        unsafe {
            slot.write(S::Field::from(Bytes::project(
                buffer::raw::Input::from_parts(input.frame, (start, len)),
            )))
        };
    }
    Ok(output.into_vec())
}
