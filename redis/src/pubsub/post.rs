use crate::{defaults, lane};
use cartel_core::feed;
use dope_manifold::desk;
use std::range;

pub struct Post {
    pub(super) text: Vec<u8>,
    pub(super) at: crate::Message<range::Range<usize>>,
}

impl feed::Post for Post {
    type Login = lane::Hello;
    type Fault = crate::Fault;
    type Report = crate::Report;
    type Error = crate::Error;
    type Text = [u8];
    type View<'l> = crate::Message<&'l [u8]>;
    type Owned = crate::Message<Vec<u8>>;
    const RETRY: desk::Retry = defaults::RETRY;

    fn name(&self) -> (bool, &[u8]) {
        let name = self.at.pattern.unwrap_or(self.at.channel);
        (self.at.pattern.is_some(), &self.text[name])
    }

    fn size(&self) -> usize {
        let crate::Message {
            channel,
            pattern,
            payload,
        } = self.at;
        let names = channel.end - channel.start + pattern.map_or(0, |name| name.end - name.start);
        names + payload.end - payload.start
    }

    fn view(&self) -> crate::Message<&[u8]> {
        crate::Message {
            channel: &self.text[self.at.channel],
            pattern: self.at.pattern.map(|pattern| &self.text[pattern]),
            payload: &self.text[self.at.payload],
        }
    }

    fn to_owned(view: crate::Message<&[u8]>) -> crate::Message<Vec<u8>> {
        crate::Message {
            channel: view.channel.into(),
            pattern: view.pattern.map(Into::into),
            payload: view.payload.into(),
        }
    }
}
