use crate::{
    api::{self, results, task::sealed::Received, traits::Sync},
    port::replies::Payload,
    reply::Error,
    schema::{self, result},
};
use dope_fiber::task::context::Context;
use std::task::{Poll, ready};

pub trait Read<'port, 'd: 'port, const ID: u8>: Sync + Sized {
    type Row: schema::Row;
    type Shape: result::Shape;
    type Output;
    fn read<D, B, G: Copy, A>(
        active: Received<'_, 'port, 'd, D, B, Self, G, ID, A>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Self::Output, Error<'d, ID>>>;
}

impl<'port, 'd: 'port, T: schema::Row, const ID: u8> Read<'port, 'd, ID> for api::ExtractAll<T> {
    type Row = T;
    type Shape = result::Rows;
    type Output = results::Collection<'port, 'd, T, ID>;

    fn read<D, B, G: Copy, A>(
        active: Received<'_, 'port, 'd, D, B, Self, G, ID, A>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Self::Output, Error<'d, ID>>> {
        results::Collection::poll(active, cx).map_err(Into::into)
    }
}

impl<'port, 'd: 'port, T: results::First<'port, 'd>, const ID: u8> Read<'port, 'd, ID>
    for api::ExtractFirst<T>
{
    type Row = T::Row;
    type Shape = T::Shape;
    type Output = T;

    fn read<D, B, G: Copy, A>(
        mut active: Received<'_, 'port, 'd, D, B, Self, G, ID, A>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<T, Error<'d, ID>>> {
        let wake = cx.completion();
        let result = ready!(active.complete().poll_first(cx.region_token(), Some(wake)))
            .and_then(|node| T::from_first(node.map(Payload::from_node)).map_err(Into::into));
        active.finish();
        Poll::Ready(result)
    }
}

impl<'port, 'd: 'port, const REQUIRED: bool, const ID: u8> Read<'port, 'd, ID>
    for api::ExtractUnit<REQUIRED>
{
    type Row = ();
    type Shape = result::Command;
    type Output = ();

    fn read<D, B, G: Copy, A>(
        mut active: Received<'_, 'port, 'd, D, B, Self, G, ID, A>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), Error<'d, ID>>> {
        let wake = cx.completion();
        let result = ready!(active.complete().poll_unit(cx.region_token(), Some(wake)));
        active.finish();
        Poll::Ready(result.map_err(Into::into))
    }
}
