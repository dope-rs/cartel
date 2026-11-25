use cartel_core::frame::Buffer;
use dope::core::driver::route;
use dope::manifold::client::session::{
    protocol::Spec,
    response::{self, work},
    turns,
};

use crate::{
    client::{
        CONNECTOR_CONNECTION_LIMIT,
        logic::{Owner, Root},
    },
    protocol::{
        self,
        parser::{frame, storage},
    },
};

/// A retained response awaiting insertion into its connection's reply queue.
pub struct Pending<'s, 'd>(
    pub(crate) frame::Stored<'s, 'd>,
    pub(crate) storage::Lane<'s, 'd>,
);

impl<'life, 's, 'd: 'life, P, L, const ID: u8>
    response::Action<'life, 'd, P, L, route::KeyTag<ID>, CONNECTOR_CONNECTION_LIMIT>
    for Pending<'s, 'd>
where
    'd: 's,
    P: Root<'d, ID, Port = crate::Port<'s, 'd, ID>>,
    L: Spec<
            'life,
            'd,
            P,
            route::KeyTag<ID>,
            CONNECTOR_CONNECTION_LIMIT,
            ConnState = protocol::ConnState,
            Send = Buffer,
        >,
{
    fn commit<A: work::Admission>(
        item: response::Committed<Self>,
        _: &mut Owner<'life, 'd, P, L, ID>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) -> response::Settlement<Self> {
        response::Settlement::Blocked(item.into_inner())
    }

    fn settle<A: work::Admission>(
        item: response::Item<Self>,
        owner: &mut Owner<'life, 'd, P, L, ID>,
        work: &mut A,
        ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) -> response::Settlement<Self> {
        let port = owner.root().port();
        let pending = item.into_inner();
        if !work.admit() {
            return response::Settlement::Yield(pending);
        }
        match port.publish_reply(pending.0, pending.1, ctx) {
            Some(pending) => response::Settlement::Blocked(pending),
            None => response::Settlement::Ready,
        }
    }
}

const _: () = {
    use std::mem;
    assert!(
        mem::size_of::<Pending<'static, 'static>>()
            == mem::size_of::<frame::Stored<'static, 'static>>()
                + mem::size_of::<storage::Lane<'static, 'static>>()
    );
    assert!(
        mem::size_of::<Option<Pending<'static, 'static>>>()
            == mem::size_of::<Option<frame::Stored<'static, 'static>>>()
                + mem::size_of::<storage::Lane<'static, 'static>>()
    );
};
