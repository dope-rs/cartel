//! Storage-preserving operations issued by one Redis runtime session.

pub(crate) mod client;

pub type Acquired<'d, C> = client::Acquired<'d, o3::mem::Lease<C, o3::mem::lease::Open>>;
