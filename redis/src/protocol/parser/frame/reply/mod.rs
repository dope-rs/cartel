use crate::{
    Bytes, ReplyFailure, client,
    protocol::parser::{
        frame::{
            Archive, Array, ArrayNode, Groups, ReplyNode,
            groups::{
                fault::Fault,
                members::{self, Members},
            },
            record,
        },
        storage::sealed::Tag,
    },
    value::{
        self,
        list::Scan,
        reply::{self, Expectation},
    },
};
use std::{mem, ops};

pub(super) mod sealed;
use sealed::items;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(pub(crate) ReplyNode<'s, 'arena, 'region>);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn value(&self) -> &value::Event<impl AsRef<[u8]>, Array<'s, 'region>> {
        self.0.get()
    }

    pub fn decode<R>(self) -> Result<R, crate::ReplyFailure<'arena, 'region, ID>>
    where
        R: TryFrom<Self>,
        R::Error: Into<crate::ReplyFailure<'arena, 'region, ID>>,
    {
        R::try_from(self).map_err(Into::into)
    }
}

const _: [(); 4 * mem::size_of::<usize>()] = [(); mem::size_of::<Reply<'_, '_, '_>>()];

impl<'s, 'a, 'd: 'a, const ID: u8, const OK: bool> TryFrom<Reply<'s, 'a, 'd, ID>>
    for value::Text<'a, 'd, OK>
{
    type Error = crate::ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        sealed::text::<ID, true, OK, _>(wire, Self::EXPECTED).map(Self)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for (crate::Bytes<'arena, 'region>, crate::Bytes<'arena, 'region>)
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (pair, seat) = record::array::<2, ID, ArrayNode<'_, '_, '_>>(wire)?;
        let spans = match items::bulks(&mut pair.nodes.cursor()) {
            Ok(spans) => spans,
            Err(node) => {
                return Err(
                    Fault::Expected(Expectation::Bulk, node).project((pair, seat.into_inner()))
                );
            }
        };
        let (nodes, frame) = pair.nodes.into_parts();
        let values = record::pair(Bytes::new(frame, seat.into_inner().bytes), spans);
        drop(nodes);
        Ok(values.map_err(crate::Error::ResponseRetain)?)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (pair, seat) = record::array::<2, ID, ArrayNode<'_, '_, '_>>(wire)?;
        Members::<false>::new(pair.reader().cursor.walk(), 2)
            .location::<false>()
            .map_err(|error| error.project((pair, seat.into_inner())))
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8, const W: usize, const N: usize> TryFrom<Reply<'s, 'a, 'd, ID>>
    for Scan<'s, 'a, 'd, W, N>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (pair, seat) = record::array::<2, ID, ArrayNode<'_, '_, '_>>(wire)?;
        let batch = seat.place(Archive::new(pair.nodes));
        let mut walk = batch.get().section().walk(pair.count);
        match Members::<false, _>::new(walk.borrow(), 2).scan::<W, N>() {
            Ok((cursor, len, bytes)) => Ok(Self((cursor, Groups::new(batch, len), bytes))),
            Err(fault) => Err(fault.project(batch)),
        }
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for (u64, Vec<Bytes<'a, 'd>>) {
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (pair, seat) = record::array::<2, ID, ArrayNode<'_, '_, '_>>(wire)?;
        let (nodes, frame) = pair.nodes.into_parts();
        let keep = seat.into_inner();
        let mut frame = Bytes::new(frame, keep.bytes);
        let mut next = nodes.cursor();
        let cursor = members::scan(record::advance(&mut next), frame.as_ref())
            .map_err(|error| error.project(&mut frame))?;
        let len = members::array_len(&record::advance(&mut next))
            .map_err(|error| error.project(&mut frame))?;
        let keys = if len == 0 {
            Vec::new()
        } else {
            items::fill::<Reply<'s, 'a, 'd, ID>, _>(next, frame, len as usize)?
        };
        Ok((cursor, keys))
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8, T> TryFrom<Reply<'s, 'a, 'd, ID>> for Vec<T>
where
    Reply<'s, 'a, 'd, ID>: items::Items<'a, 'd, T, Error = ReplyFailure<'a, 'd, ID>>,
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let Some((array, seat)) = record::array::<0, ID, Option<ArrayNode<'_, '_, '_>>>(wire)?
        else {
            return Ok(Vec::new());
        };
        let width = <Reply<'s, 'a, 'd, ID> as items::Items<'a, 'd, T>>::WIDTH;
        let rows = reply::rows(array.len(), width)?;
        items::collect::<Reply<'s, 'a, 'd, ID>, T>(array.nodes, seat.into_inner(), rows)
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>>
    for Vec<Option<client::GeoCoord>>
{
    type Error = ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        use o3::alloc::array::raw::{Block, Fill};
        let Some((array, seat)) = record::array::<0, ID, Option<ArrayNode<'_, '_, '_>>>(wire)?
        else {
            return Ok(Vec::new());
        };
        let mut reader = array.reader();
        let mut input = Members::<false>::new(reader.cursor.walk(), array.len);
        let block = Block::try_new(array.len(), ()).map_err(crate::Error::Allocation)?;
        let mut fill = Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => match input.coordinate::<false>() {
                    Ok(value) => vacant.insert(value),
                    Err(error) => return Err(error.project((array, seat.into_inner()))),
                },
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for Vec<i64> {
    type Error = ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        use o3::alloc::array::raw::{Block, Fill};
        let Some((array, seat)) = record::array::<0, ID, Option<ArrayNode<'_, '_, '_>>>(wire)?
        else {
            return Ok(Vec::new());
        };
        let mut next = array.nodes.cursor();
        let block = Block::try_new(array.len(), ()).map_err(crate::Error::Allocation)?;
        let mut fill = Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let node = record::advance(&mut next);
                    match node.tag() {
                        Tag::Integer => vacant.insert(node.payload() as i64),
                        _ => {
                            let fault = Fault::Expected(Expectation::Integer, node);
                            return Err(fault.project((array, seat.into_inner())));
                        }
                    }
                }
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }
}
