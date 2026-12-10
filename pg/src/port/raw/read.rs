use crate::{
    api::{self, results, traits::Sync},
    port::{Registration, replies::Payload},
    reply::Error,
    schema::{self, result},
};
use dope::core::executor::task::context::Context;
use std::{
    ptr,
    task::{Poll, ready},
};

pub trait Read<'port, 'd: 'port>: Sync {
    type Row: schema::Row;
    type Shape: result::Shape;
    type Output;
    /// # Safety
    /// The owner registered this shape and retires the terminal exactly once on Ready.
    unsafe fn read<const ID: u8>(
        terminal: &mut Registration<'port, 'd>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Self::Output, Error<'d, ID>>>;
}

impl<'port, 'd: 'port, T: schema::Row> Read<'port, 'd> for api::ExtractAll<T> {
    type Row = T;
    type Shape = result::Rows;
    type Output = results::Collection<'port, 'd, T>;

    unsafe fn read<const ID: u8>(
        terminal: &mut Registration<'port, 'd>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Self::Output, Error<'d, ID>>> {
        let wake = cx.completion();
        unsafe { terminal.poll_all(cx.region_token(), Some(wake)) }
            .map_ok(|batch| unsafe { results::Collection::new(batch) })
            .map_err(Into::into)
    }
}

impl<'port, 'd: 'port, T: results::First<'port, 'd>> Read<'port, 'd> for api::ExtractFirst<T> {
    type Row = T::Row;
    type Shape = T::Shape;
    type Output = T;

    unsafe fn read<const ID: u8>(
        terminal: &mut Registration<'port, 'd>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<T, Error<'d, ID>>> {
        let wake = cx.completion();
        let result = ready!(terminal.poll_first(cx.region_token(), Some(wake)))
            .and_then(|node| T::from_first(node.map(Payload::from_node)).map_err(Into::into));
        unsafe { ptr::read(terminal) }.retire();
        Poll::Ready(result)
    }
}

impl<'port, 'd: 'port, const REQUIRED: bool> Read<'port, 'd> for api::ExtractUnit<REQUIRED> {
    type Row = ();
    type Shape = result::Command;
    type Output = ();

    unsafe fn read<const ID: u8>(
        terminal: &mut Registration<'port, 'd>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<(), Error<'d, ID>>> {
        let wake = cx.completion();
        let result = ready!(terminal.poll_unit(cx.region_token(), Some(wake))).map_err(Into::into);
        unsafe { ptr::read(terminal) }.retire();
        Poll::Ready(result)
    }
}
