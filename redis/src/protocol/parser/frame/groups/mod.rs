use crate::{
    protocol::parser::{
        self,
        frame::{
            Archive, Bulk, Data, Exact, GroupNode, Held, Iter, Maybe, Placed, Row, Scored, Scores,
            Seat, record, reply::sealed::items, values::Values,
        },
        storage::{Length, sealed::Tag},
    },
    value::{list, reply::Decode},
};
use fault::Payload as _;
use o3::{
    buffer::storage,
    mem::{Rejected, slot},
};
use std::{mem, ops::ControlFlow, str};

pub(in crate::protocol::parser::frame) mod fault;
pub(in crate::protocol::parser::frame) mod members;
mod shape;

pub(super) use shape::Shape;

pub(super) enum Owner<'s, 'a, 'd, K, T> {
    Rows(Placed<'s, 'a, 'd, T>, u32),
    Nil(Seat<'s, 'a, 'd>),
    Empty(K),
}

impl<K, T> Owner<'_, '_, '_, K, T> {
    pub(super) fn rows(&self) -> Option<(&T, u32)> {
        match self {
            Self::Rows(batch, len) => Some((batch.get(), *len)),
            Self::Nil(_) | Self::Empty(_) => None,
        }
    }

    pub(super) fn len(&self) -> u32 {
        self.rows().map_or(0, |rows| rows.1)
    }
}

/// A retained child array carrying its validated row form.
pub struct Groups<'s, 'arena, 'region, const W: usize, K = Bulk<W>> {
    pub(super) owner: Owner<'s, 'arena, 'region, K, Archive<'s, 'region>>,
}

impl<'s, 'a, 'region, const W: usize, K> Groups<'s, 'a, 'region, W, K> {
    pub(super) fn new(batch: GroupNode<'s, 'a, 'region>, len: u32) -> Self {
        Self {
            owner: Owner::Rows(batch, len),
        }
    }

    pub(super) fn archive(&self) -> &Archive<'s, 'region> {
        let Some((archive, _)) = self.owner.rows() else {
            unreachable!("rows")
        };
        archive
    }

    pub fn len(&self) -> usize {
        self.owner.len() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> Iter<'_, 's, 'region, K>
    where
        K: Copy,
    {
        match self.owner.rows() {
            Some((archive, len)) => Iter::new(record::resume::<0>(archive), len),
            None => Iter::empty(),
        }
    }
}

impl<'a, 's, 'region, const W: usize, K> IntoIterator for &'a Groups<'s, '_, 'region, W, K>
where
    K: Copy,
    Iter<'a, 's, 'region, K>: Iterator,
{
    type Item = <Iter<'a, 's, 'region, K> as Iterator>::Item;
    type IntoIter = Iter<'a, 's, 'region, K>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

fn chunks<const W: usize>(actual: u32) -> Result<u32, Length> {
    let width = Bulk::<W>::WIDTH;
    if !actual.is_multiple_of(width.get()) {
        return Err(Length {
            width: W,
            actual: actual as usize,
        });
    }
    Ok(actual / width)
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 1> {
    pub fn try_exact<const N: usize>(
        self,
    ) -> Result<Exact<'s, 'arena, 'region, N>, Rejected<Self, Length>> {
        if let Err(cause) = record::exact::<N, _>(&self) {
            return Err(Rejected::new(self, cause));
        }
        let Owner::Rows(batch, _) = self.owner else {
            unreachable!("exact")
        };
        Ok(Exact { batch })
    }

    pub fn try_chunks<const N: usize>(
        self,
    ) -> Result<Groups<'s, 'arena, 'region, N>, Rejected<Self, Length>> {
        match chunks::<N>(self.owner.len()) {
            Ok(len) => Ok(self.reshape(len)),
            Err(cause) => Err(Rejected::new(self, cause)),
        }
    }
}

impl<'s, 'a, 'd> Groups<'s, 'a, 'd, 2> {
    pub fn scan_values<E>(self) -> Values<'s, 'a, 'd, E> {
        match self.owner {
            Owner::Rows(batch, len) => {
                let (archive, seat) = batch.take();
                Values::new(seat, Some(archive), len)
            }
            Owner::Nil(seat) => Values::new(seat, None, 0),
        }
    }
}

impl<'s, 'arena, 'region> Groups<'s, 'arena, 'region, 2, Scored> {
    pub fn try_text(
        self,
    ) -> Result<Scores<'s, 'arena, 'region>, Rejected<Self, (usize, str::Utf8Error)>> {
        let (batch, len) = match self.owner {
            Owner::Rows(batch, len) => (batch, len),
            Owner::Nil(seat) => return Ok(Scores(Owner::Nil(seat))),
        };
        let (archive, seat) = batch.take();
        let (nodes, frame) = archive.into_chain().into_parts();
        let nested = matches!(nodes.cursor().next(), Some((Tag::Array, _)));
        match storage::raw::Pairs::try_new(nodes, frame, nested) {
            Ok(pairs) => Ok(Scores(Owner::Rows(seat.place(pairs), len))),
            Err(error) => {
                let ((nodes, frame), (index, Some(cause))) = error.into_parts() else {
                    unreachable!("pairs")
                };
                let batch = seat.place(Archive::new(nodes.bind(frame)));
                Err(Rejected::new(
                    Self::new(batch, len),
                    (index as usize, cause),
                ))
            }
        }
    }
}

impl<'s, 'arena, 'region, const W: usize> Groups<'s, 'arena, 'region, W> {
    fn reshape<const N: usize>(self, len: u32) -> Groups<'s, 'arena, 'region, N> {
        Groups {
            owner: match self.owner {
                Owner::Rows(batch, _) => Owner::Rows(batch, len),
                Owner::Nil(seat) => Owner::Nil(seat),
            },
        }
    }

    pub fn into_bulks(self) -> Groups<'s, 'arena, 'region, 1> {
        let count = self.owner.len() * Bulk::<W>::WIDTH.get();
        self.reshape(count)
    }

    pub fn first<'p>(
        self,
        place: &'p mut mem::MaybeUninit<Self>,
    ) -> ControlFlow<slot::Occupied<'p, Self>, Row<'p, 's, 'arena, 'region, W>> {
        let len = self.owner.len();
        record::next_row::<W, 0>(slot::Vacant::new(place).insert(self), len)
    }

    pub(super) fn take_frame(self) -> (Data<'region>, Held<'arena, 'region>) {
        let Owner::Rows(batch, _) = self.owner else {
            unreachable!("row")
        };
        let (archive, held) = batch.into_parts();
        (archive.into_chain().into_parts().1, held)
    }
}

impl Default for Groups<'_, '_, '_, 1, Maybe> {
    fn default() -> Self {
        Self {
            owner: Owner::Empty(Maybe),
        }
    }
}

impl<'arena, 'region> Groups<'_, 'arena, 'region, 1, Maybe> {
    pub fn into_member(self, index: usize) -> Option<Option<crate::Bytes<'arena, 'region>>> {
        let (batch, _) = record::optional(self, index)?;
        let (tag, span) = batch.get().cursor().nth(index)?;
        Some(matches!(tag, Tag::Bulk).then(|| batch.bytes(parser::Span(span))))
    }

    pub fn try_into_vec(self) -> Result<Vec<Option<crate::Bytes<'arena, 'region>>>, list::Error> {
        match record::optional(self, 0) {
            Some((batch, len)) => {
                let (archive, held) = batch.into_parts();
                items::collect::<Maybe, _>(archive.into_chain(), held, len)
            }
            None => Ok(Vec::new()),
        }
    }

    pub fn try_array<const N: usize>(
        &self,
    ) -> Result<[Option<&[u8]>; N], Decode<crate::Bytes<'arena, 'region>>> {
        record::maybe_array::<N>(self).map_err(|length| Decode::ArrayLength {
            expected: length.width,
            actual: length.actual,
        })
    }
}
