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
