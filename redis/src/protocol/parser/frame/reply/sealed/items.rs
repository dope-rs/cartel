use crate::{
    Bytes, ReplyFailure,
    protocol::parser::{
        Cursor, Node, Span, Tape,
        frame::{self, Data, Maybe, Reply, groups::fault::Fault, record},
        storage::sealed::Tag,
    },
    value::{
        list,
        reply::{Expectation, Failure, Output},
    },
};
use std::ops;

pub(in crate::protocol::parser::frame) struct Input<'s, 'a, 'd> {
    nodes: Cursor<'s, 's, (), ()>,
    frame: Bytes<'a, 'd>,
    original: Option<Original>,
}

pub(in crate::protocol::parser::frame) fn bulks<const N: usize, P>(
    cursor: &mut Cursor<'_, '_, P, ()>,
) -> Result<[Span; N], Node> {
    let mut spans = [Span(0); N];
    for span in &mut spans {
        let node = record::advance(cursor);
        *span = node.bulk().ok_or(node)?;
    }
    Ok(spans)
}

struct Original {
    row: usize,
    second: bool,
    span: Span,
}

impl<'a, 'd> Input<'_, 'a, 'd> {
    fn bulks<const N: usize, C>(&mut self) -> Result<[Span; N], Failure<C, Bytes<'a, 'd>>> {
        bulks(&mut self.nodes)
            .map_err(|node| Fault::Expected(Expectation::Bulk, node).project(&mut self.frame))
    }

    fn retain<F: Output<Bytes<'a, 'd>> + Default>(
        &mut self,
        row: usize,
        second: bool,
        span: Span,
    ) -> Result<F, list::Error> {
        if self.original.is_none() && span.nonempty().is_some() {
            self.original = Some(Original { row, second, span });
            return Ok(F::default());
        }
        Ok(F::from(
            record::share(&self.frame, span).map_err(list::Error::Retain)?,
        ))
    }
}

pub(in crate::protocol::parser::frame) trait Items<'a, 'd: 'a, T> {
    type Field: Output<Bytes<'a, 'd>> + Default;
    type Error: From<list::Error>;
    const WIDTH: usize = 1;
    fn read(input: &mut Input<'_, 'a, 'd>, row: usize) -> Result<T, Self::Error>;
    fn field(value: &mut T, second: bool) -> &mut Self::Field;
}

impl<'a, 'd> Items<'a, 'd, Option<Bytes<'a, 'd>>> for Maybe {
    type Field = Option<Bytes<'a, 'd>>;
    type Error = list::Error;
    fn field(value: &mut Self::Field, _: bool) -> &mut Self::Field {
        value
    }
    fn read(input: &mut Input<'_, 'a, 'd>, row: usize) -> Result<Self::Field, Self::Error> {
        match record::advance(&mut input.nodes).bulk() {
            Some(span) => input.retain(row, false, span),
            None => Ok(None),
        }
    }
}

impl<'a, 'd, const ID: u8, T: Output<Bytes<'a, 'd>> + Default> Items<'a, 'd, T>
    for Reply<'_, 'a, 'd, ID>
{
    type Field = T;
    type Error = ReplyFailure<'a, 'd, ID>;
    fn field(value: &mut T, _: bool) -> &mut T {
        value
    }
    fn read(input: &mut Input<'_, 'a, 'd>, row: usize) -> Result<T, Self::Error> {
        let node = record::advance(&mut input.nodes);
        match node.tag() {
            Tag::Bulk => Ok(input.retain(row, false, Span(node.payload()))?),
            Tag::Nil if let Some(nil) = T::NIL => Ok(nil),
            _ => Err(Fault::Expected(T::EXPECTED, node).project(&mut input.frame)),
        }
    }
}

impl<'a, 'd, const ID: u8> Items<'a, 'd, (Bytes<'a, 'd>, Bytes<'a, 'd>)> for Reply<'_, 'a, 'd, ID> {
    type Field = Bytes<'a, 'd>;
    type Error = ReplyFailure<'a, 'd, ID>;
    const WIDTH: usize = 2;
    fn field(value: &mut (Self::Field, Self::Field), second: bool) -> &mut Self::Field {
        if second { &mut value.1 } else { &mut value.0 }
    }
    fn read(
        input: &mut Input<'_, 'a, 'd>,
        row: usize,
    ) -> Result<(Self::Field, Self::Field), Self::Error> {
        let [a, b] = input.bulks()?;
        Ok((input.retain(row, false, a)?, input.retain(row, true, b)?))
    }
}

impl<'a, 'd, const ID: u8> Items<'a, 'd, (Bytes<'a, 'd>, f64)> for Reply<'_, 'a, 'd, ID> {
    type Field = Bytes<'a, 'd>;
    type Error = ReplyFailure<'a, 'd, ID>;
    const WIDTH: usize = 2;
    fn field(value: &mut (Self::Field, f64), _: bool) -> &mut Self::Field {
        &mut value.0
    }
    fn read(input: &mut Input<'_, 'a, 'd>, row: usize) -> Result<(Self::Field, f64), Self::Error> {
        let [member] = input.bulks()?;
        let score = frame::number(record::advance(&mut input.nodes), &input.frame)
            .map_err(|error| error.project(&mut input.frame))?;
        Ok((input.retain(row, false, member)?, score))
    }
}

pub(in crate::protocol::parser::frame) fn collect<'a, 'd, S: Items<'a, 'd, T>, T>(
    batch: Tape<'_, Data<'d>>,
    keep: frame::Held<'a, 'd>,
    len: usize,
) -> Result<Vec<T>, S::Error> {
    let (nodes, frame) = batch.into_parts();
    fill::<S, T>(nodes.cursor(), Bytes::new(frame, keep.bytes), len)
}

pub(in crate::protocol::parser::frame) fn fill<'a, 'd, S: Items<'a, 'd, T>, T>(
    nodes: Cursor<'_, '_, (), ()>,
    frame: Bytes<'a, 'd>,
    len: usize,
) -> Result<Vec<T>, S::Error> {
    use o3::alloc::array::raw::{Block, Fill};
    let output = Block::try_new(len, ()).map_err(list::Error::Allocation)?;
    let mut input = Input {
        nodes,
        frame,
        original: None,
    };
    let mut fill = Fill::new(output);
    let mut output = loop {
        fill = match fill.next() {
            ops::ControlFlow::Continue(vacant) => {
                let value = S::read(&mut input, vacant.index())?;
                vacant.insert(value)
            }
            ops::ControlFlow::Break(block) => break block,
        };
    };
    if let Some(Original { row, second, span }) = input.original {
        let Some(item) = output.get_mut(row) else {
            unreachable!("row")
        };
        *S::field(item, second) = S::Field::from(record::project(input.frame, span));
    }
    Ok(output.into_vec())
}
