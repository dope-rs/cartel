use crate::{
    Bytes, ReplyFailure, client,
    protocol::parser::{
        frame::{
            self, Array, LiveArray, ReplyNode,
            groups::fault::Fault,
            members::{Decode, Members},
            rows,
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

impl<'s, 'arena, 'region: 'arena, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    fn pair(self) -> Result<LiveArray<'s, 'arena, 'region>, ReplyFailure<'arena, 'region, ID>> {
        frame::raw::array::<2, ID, _>(self)
    }
}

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
        let (pair, mut first) = wire.pair()?;
        let spans = match pair.get().nodes.try_bulks(&mut first) {
            Ok(spans) => spans,
            Err(node) => {
                return Err(Fault::Expected(Expectation::Bulk, node.into()).project(pair));
            }
        };
        let (Array { frame, nodes, .. }, keep) = pair.into_parts();
        let values = frame::raw::pair(crate::Bytes::new(frame, keep.into_parts().0), spans);
        drop(nodes);
        Ok(values.map_err(crate::Error::ResponseRetain)?)
    }
}

impl<'s, 'arena, 'region: 'arena, const ID: u8> TryFrom<Reply<'s, 'arena, 'region, ID>>
    for client::GeoCoord
{
    type Error = crate::ReplyFailure<'arena, 'region, ID>;

    fn try_from(wire: Reply<'s, 'arena, 'region, ID>) -> Result<Self, Self::Error> {
        let (pair, first) = wire.pair()?;
        Members::<false>::new(pair.get(), first, 2)
            .location::<false>()
            .map_err(|error| error.project(pair))
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8, const W: usize, const N: usize> TryFrom<Reply<'s, 'a, 'd, ID>>
    for Scan<'s, 'a, 'd, W, N>
{
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (pair, first) = wire.pair()?;
        match rows::Scan::<W, N>::read(&mut Members::<false>::new(pair.get(), first, 2), 2) {
            Ok((cursor, keys, bytes)) => Ok(Self((cursor, pair.groups(keys), bytes))),
            Err(fault) => Err(fault.project(pair)),
        }
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>> for (u64, Vec<Bytes<'a, 'd>>) {
    type Error = ReplyFailure<'a, 'd, ID>;

    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        let (pair, first) = wire.pair()?;
        let mut members = Members::<false>::new(pair.get(), first, 2);
        let (cursor, len) = match members.scan_header() {
            Ok(header) => header,
            Err(error) => return Err(error.project(pair)),
        };
        let first = members.next;
        let keys = if len == 0 {
            Vec::new()
        } else {
            items::collect::<Reply<'s, 'a, 'd, ID>, _>(pair, first, len as usize)?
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
        let Some((owner, first)) = frame::raw::array::<0, ID, _>(wire)? else {
            return Ok(Vec::new());
        };
        let width = <Reply<'s, 'a, 'd, ID> as items::Items<'a, 'd, T>>::WIDTH;
        let rows = reply::rows(owner.get().len(), width)?;
        items::collect::<Reply<'s, 'a, 'd, ID>, T>(owner, first, rows)
    }
}

impl<'s, 'a, 'd: 'a, const ID: u8> TryFrom<Reply<'s, 'a, 'd, ID>>
    for Vec<Option<client::GeoCoord>>
{
    type Error = ReplyFailure<'a, 'd, ID>;
    fn try_from(wire: Reply<'s, 'a, 'd, ID>) -> Result<Self, Self::Error> {
        use o3::alloc::array::raw::{Block, Fill};
        let Some((owner, first)) = frame::raw::array::<0, ID, _>(wire)? else {
            return Ok(Vec::new());
        };
        let array = owner.get();
        let mut input = Members::<false>::new(array, first, array.len);
        let block = Block::try_new(array.len(), ()).map_err(crate::Error::Allocation)?;
        let mut fill = Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => match input.coordinate::<false>() {
                    Ok(value) => vacant.insert(value),
                    Err(error) => return Err(error.project(owner)),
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
        let Some((owner, mut next)) = frame::raw::array::<0, ID, _>(wire)? else {
            return Ok(Vec::new());
        };
        let array = owner.get();
        let block = Block::try_new(array.len(), ()).map_err(crate::Error::Allocation)?;
        let mut fill = Fill::new(block);
        loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let node = array.nodes.advance(&mut next);
                    match node.tag() {
                        Tag::Integer => vacant.insert(node.payload() as i64),
                        _ => {
                            let fault = Fault::Expected(Expectation::Integer, node.into());
                            return Err(fault.project(owner));
                        }
                    }
                }
                ops::ControlFlow::Break(block) => return Ok(block.into_vec()),
            };
        }
    }
}
