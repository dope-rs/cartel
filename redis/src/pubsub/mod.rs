use crate::{config, lane};
use cartel_core::feed;
use dope_fiber::{
    ask::{self, part},
    resource,
};
use std::num;

pub(super) mod listener;
pub(super) mod message;
mod post;

pub(crate) use post::Post;

pub(crate) type Feed = feed::Feed<Post>;
pub(crate) type Line<'d> = feed::Line<'d, Post>;

fn name(text: &[u8], is_glob: bool) -> Result<feed::Name<[u8]>, crate::Error> {
    use crate::defaults::NAME;
    if text.len() > NAME {
        return Err(crate::Error::Room {
            need: text.len(),
            spare: NAME,
        });
    }
    let text = text.into();
    Ok(feed::Name { is_glob, text })
}

#[derive(Clone, Copy)]
pub struct PubSub {
    handle: ask::Handle<Feed>,
    most: u32,
}

impl From<ask::Handle<Feed>> for PubSub {
    fn from(handle: ask::Handle<Feed>) -> Self {
        use crate::defaults::BACKLOG;
        let most = BACKLOG;
        Self { handle, most }
    }
}

impl resource::Remote for PubSub {
    type Config = crate::Config;
    type Error = config::Error;
    type Pool = Feed;
    type Link<'d, H, I> = lane::Push<'d, H, I>;

    fn most(_: &crate::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open(config: &crate::Config) -> Result<resource::Address<Feed>, config::Error> {
        use cartel_core::feed::Own;
        let (peer, hello) = config.open()?;
        let own = Own::new(hello);
        Ok(resource::Address { peer, own })
    }
}

impl PubSub {
    pub fn most(self, bytes: u32) -> Self {
        Self {
            most: bytes,
            ..self
        }
    }

    pub fn subscribe(
        self,
        channel: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<listener::Listener, crate::Error>> {
        part::Safe(dope_fiber::block! {
            let name = name(channel.as_ref(), false)?;
            feed::Ear::open(self.handle, self.most, name).await.map(listener::Listener)
        })
    }

    pub fn psubscribe(
        self,
        pattern: impl AsRef<[u8]>,
    ) -> impl dope_fiber::Op<Output = Result<listener::Listener, crate::Error>> {
        part::Safe(dope_fiber::block! {
            let name = name(pattern.as_ref(), true)?;
            feed::Ear::open(self.handle, self.most, name).await.map(listener::Listener)
        })
    }
}
