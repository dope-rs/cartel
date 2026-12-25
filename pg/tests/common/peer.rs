use dope_test::play;
use std::{pin, task};

/// waits for the bytes of a step, then says its reply
pub struct Peer {
    script: play::Script,
    chunk: usize,
    /// hangs up behind its steps
    pub eof: bool,
}

impl Peer {
    pub fn new(chunk: usize) -> Self {
        Self::on(play::Net::new(), 1, chunk)
    }

    pub fn on(net: play::Net, slot: u32, chunk: usize) -> Self {
        Self {
            script: play::Script::new(&net, slot),
            chunk,
            eof: false,
        }
    }

    pub fn step(&mut self, send: &[u8], reply: &[u8]) {
        self.script.step(send, reply);
    }

    pub fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let size = body.len() as u32 + 4;
        [&[tag], &size.to_be_bytes()[..], body].concat()
    }

    /// goes through all steps, then hangs up if `eof` is set
    pub fn drive(&mut self) -> impl dope_fiber::Op<Output = ()> {
        use std::mem::take;
        if take(&mut self.eof) {
            self.step(b"", b"");
        }
        self
    }

    /// what has come and belongs to no step
    pub fn rest(&mut self) -> Vec<u8> {
        self.script.rest()
    }
}

impl dope_fiber::Op for &mut Peer {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope::timer::Due;
        let peer = self.get_mut();
        if peer.script.turn::<false>(turn.now(), peer.chunk).is_break() {
            return task::Poll::Ready(());
        }
        turn.by(Due::PAST);
        task::Poll::Pending
    }
}
