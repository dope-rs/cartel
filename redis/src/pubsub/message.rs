use crate::pubsub;
use std::range;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Message<T> {
    pub channel: T,
    pub pattern: Option<T>,
    pub payload: T,
}

impl Message<&[u8]> {
    pub(crate) fn within(&self, text: &[u8]) -> Option<Message<range::Range<usize>>> {
        let pattern = match self.pattern {
            Some(pattern) => Some(text.subslice_range(pattern)?),
            None => None,
        };
        Some(Message {
            channel: text.subslice_range(self.channel)?,
            pattern,
            payload: text.subslice_range(self.payload)?,
        })
    }
}

impl Message<range::Range<usize>> {
    pub(crate) const fn of(self, text: Vec<u8>) -> pubsub::Post {
        pubsub::Post { text, at: self }
    }
}
