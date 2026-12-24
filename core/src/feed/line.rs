use crate::feed;
use dope::wake;
use dope_manifold::{desk, io, log};
use std::fmt;

type Wait<'d, P> = (
    desk::Tag<'d, feed::Feed<P>>,
    feed::Name<<P as feed::Post>::Text>,
);

/// the side of the connection: what the server is told, and what it says
pub struct Line<'d, P: feed::Post> {
    hub: feed::Shared<P>,
    waits: Vec<Wait<'d, P>>,
    is_held: Option<bool>,
    rests: bool,
}

impl<'d, P: feed::Post> Line<'d, P> {
    pub fn up<U: desk::Pool<Own = feed::Own<P>>>(desk: &desk::Desk<'d, U>) -> Self {
        Self {
            hub: desk.own.hub.clone(),
            waits: Vec::new(),
            is_held: None,
            rests: false,
        }
    }

    pub fn most(&self) -> usize {
        self.hub.borrow().most()
    }

    pub fn post(&self, post: P) {
        self.hub.borrow_mut().post(post);
    }

    pub fn miss(&self, is_glob: bool, name: &P::Text) {
        self.hub.borrow_mut().miss(is_glob, name);
    }

    pub fn told<U: desk::Pool<Own = feed::Own<P>>>(
        &self,
        desk: &mut desk::Desk<'d, U>,
        lane: &mut desk::Lane<'d, U>,
        said: feed::Said<'_, P>,
    ) -> Result<(), feed::Unasked> {
        lane.clean(desk);
        self.hub.borrow_mut().told(said)
    }

    pub fn serve(
        &mut self,
        desk: &mut desk::Desk<'d, feed::Feed<P>>,
        lane: &mut desk::Lane<'d, feed::Feed<P>>,
        wake: wake::Wake<'d>,
    ) {
        let hub = self.hub.borrow();
        hub.row.register(wake);
        while let Some(next) = lane.pull(desk, wake) {
            use dope_manifold::desk::Next;
            match next {
                Next::Reset(never) => match never {},
                Next::Query(pull) => self.waits.push(pull.mark(0)),
            }
        }
        let mut at = 0;
        while let Some((_, name)) = self.waits.get(at) {
            let Some(end) = hub.end(name) else {
                at += 1;
                continue;
            };
            let (tag, _) = self.waits.swap_remove(at);
            tag.done(desk, end);
        }
        let is_held = !hub.is_empty();
        if self.is_held != Some(is_held)
            && let Some(group) = desk.group(0)
        {
            group.hold(desk, u32::from(is_held));
            self.is_held = Some(is_held);
        }
    }

    pub fn word(&self) -> Option<feed::Word<'_, P>> {
        feed::Word::next(self.hub.borrow_mut())
    }

    pub fn rest(&mut self, is_begun: bool) -> io::Step {
        self.rests = !is_begun && self.hub.borrow().is_quiet();
        if self.rests {
            io::Step::Rest
        } else {
            io::Step::Read
        }
    }

    pub fn is_late(&self) -> bool {
        !self.rests || self.is_held != Some(true)
    }

    pub fn end<L: log::Log>(self, peer: Option<impl fmt::Display>, fault: P::Fault) {
        if self.hub.borrow_mut().lost() != 0
            && let Some(peer) = peer
        {
            L::warn(format_args!("{peer}: {fault}, its listeners are told"));
        }
    }
}
