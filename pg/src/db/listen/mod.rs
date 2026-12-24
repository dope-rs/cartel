use crate::{config, lane};
use cartel_core::feed;
use dope_fiber::{ask, resource};
use std::num;

mod link;
pub(crate) mod listener;
mod post;

pub(crate) use link::Link;
pub(crate) use post::Post;

type Feed = feed::Feed<Post>;

#[derive(Clone, Copy)]
pub struct Listen(ask::Handle<Feed>);

impl From<ask::Handle<Feed>> for Listen {
    fn from(handle: ask::Handle<Feed>) -> Self {
        Self(handle)
    }
}

impl resource::Remote for Listen {
    type Config = crate::Config;
    type Error = config::Error;
    type Pool = Feed;
    type Link<'d, H, I> = lane::Side<Link<'d>, H, I>;

    fn most(_: &crate::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open(config: &crate::Config) -> Result<resource::Address<Feed>, config::Error> {
        use cartel_core::feed::Own;
        let (peer, login) = config.open(0)?;
        let own = Own::new(login);
        Ok(resource::Address { peer, own })
    }
}

impl Listen {
    pub fn listen(
        self,
        channel: &str,
    ) -> impl dope_fiber::Op<Output = Result<listener::Listener, crate::Error>> {
        use crate::defaults::BACKLOG;
        use cartel_core::feed::Ear;
        use dope_fiber::{ask::part::Safe, block};
        Safe(block! {
            let name = listener::name(channel)?;
            Ear::open(self.0, BACKLOG, name).await.map(listener::Listener)
        })
    }
}
