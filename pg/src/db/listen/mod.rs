use crate::{config, lane};
use cartel_core::feed;
use dope_fiber::{ask, resource};
use dope_manifold::{io::layer, log};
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
    type Link<'d, H, I, T: layer::Client> = lane::Side<Link<'d>, H, I, T>;

    fn most(_: &crate::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open<T: layer::Client>(
        config: &crate::Config,
    ) -> Result<resource::Address<Feed, T>, config::Error> {
        use cartel_core::feed::Own;
        let (peer, login) = config.open(0)?;
        let tls = config.tls::<T>(&peer)?;
        let own = Own::new(login);
        Ok(resource::Address { peer, tls, own })
    }

    fn judge<T: layer::Client, L: log::Log>(config: &crate::Config, _: &mut resource::Faults) {
        config.warn::<T, L>();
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
