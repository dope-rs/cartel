use crate::{defaults, login};
use cartel_core::feed;
use dope_manifold::desk;

pub struct Post {
    pub(super) pid: u32,
    pub(super) channel: usize,
    pub(super) text: Box<str>,
}

impl feed::Post for Post {
    type Login = login::State;
    type Fault = crate::Fault;
    type Report = crate::Report;
    type Error = crate::Error;
    type Text = str;
    type View<'l> = crate::Notification<&'l str>;
    type Owned = crate::Notification<String>;
    const RETRY: desk::Retry = defaults::RETRY;

    fn name(&self) -> (bool, &str) {
        (false, &self.text[..self.channel])
    }

    fn size(&self) -> usize {
        self.text.len()
    }

    fn view(&self) -> crate::Notification<&str> {
        let (channel, payload) = self.text.split_at(self.channel);
        crate::Notification {
            pid: self.pid,
            channel,
            payload,
        }
    }

    fn to_owned(view: crate::Notification<&str>) -> crate::Notification<String> {
        crate::Notification {
            pid: view.pid,
            channel: view.channel.into(),
            payload: view.payload.into(),
        }
    }
}
