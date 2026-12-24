use crate::pubsub;
use cartel_core::feed;
use dope_fiber::ask::{self, part};

pub struct Subscriber(pub(super) feed::Ear<pubsub::Post>);

impl Subscriber {
    pub fn subscribe(
        &mut self,
        channel: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! { self.0.join(pubsub::name(channel.as_ref(), false)?).await })
    }

    pub fn unsubscribe(
        &mut self,
        channel: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(
            dope_fiber::block! { self.0.leave(pubsub::name(channel.as_ref(), false)?).await },
        )
    }

    pub fn psubscribe(
        &mut self,
        pattern: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! { self.0.join(pubsub::name(pattern.as_ref(), true)?).await })
    }

    pub fn punsubscribe(
        &mut self,
        pattern: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        part::Safe(dope_fiber::block! { self.0.leave(pubsub::name(pattern.as_ref(), true)?).await })
    }

    pub fn next<'a>(&'a mut self) -> ask::Asked<feed::Next<'a, pubsub::Post>> {
        self.0.hear()
    }
}
