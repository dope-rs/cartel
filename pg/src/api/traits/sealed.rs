use crate::port::replies;
use cartel_core::reply;

pub trait Sealed {}

impl<'port, 'd: 'port> Sealed for reply::Batch<'port, 'd, replies::Row<'d>, replies::ReplyFailure<'d>, replies::Tag<'d>> {}
