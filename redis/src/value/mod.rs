use crate::{client, protocol::parser};
use cartel_core::reply::{retain, usage};
use parser::frame;

/// One validated response in its original reply node.
pub struct Reply<'s, 'arena, 'region, const ID: u8 = 0>(
    pub(crate)  retain::Node<
        'arena,
        'region,
        frame::Stored<'s, 'region>,
        usage::Counted,
        retain::Held<'arena, 'region>,
    >,
);

impl<'s, 'arena, 'region, const ID: u8> Reply<'s, 'arena, 'region, ID> {
    pub fn value(&self) -> &Event<impl AsRef<[u8]>, frame::Array<'s, 'region>> {
        self.0.get()
    }

    pub fn decode<R>(self) -> Result<R, client::ReplyError<'arena, 'region, ID>>
    where
        R: TryFrom<Self>,
        R::Error: Into<client::ReplyError<'arena, 'region, ID>>,
    {
        R::try_from(self).map_err(Into::into)
    }
}

mod bytes;
pub mod list;
pub mod reply;
pub(crate) mod scalar;

pub use bytes::Bytes;

#[derive(Clone, Copy, Debug)]
pub enum Event<B, A> {
    Nil,
    Ok,
    Status(B),
    Integer(i64),
    Bulk(B),
    Array(A),
    Error(B),
}

const _: [(); 4 * std::mem::size_of::<usize>()] = [(); std::mem::size_of::<Reply<'_, '_, '_>>()];
