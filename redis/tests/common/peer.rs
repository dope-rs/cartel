use dope::timer;
use dope_test::play;
use std::{cell, pin, task};

/// a Redis that the test plays: each connection is opened as it should be, what follows is written down
#[derive(Default)]
pub struct Peer(pub play::Net, cell::Cell<bool>);

struct Exchange<'a> {
    peer: &'a Peer,
    send: Option<&'a [u8]>,
    reply: &'a [u8],
    chunk: usize,
    end: Option<timer::Due>,
    is_last: bool,
}

impl Peer {
    pub const TURN: std::time::Duration = std::time::Duration::from_millis(1);
    pub const HELLO: &[u8] = b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n";
    pub const TRACK: &[u8] = b"*3\r\n$6\r\nCLIENT\r\n$8\r\nTRACKING\r\n$2\r\nON\r\n";
    /// what it says to HELLO
    pub const MET: &[u8] = b"%2\r\n$7\r\nversion\r\n$5\r\n7.4.0\r\n$5\r\nproto\r\n:3\r\n";

    /// the answer to an opening without a password
    fn meet(sent: &[u8]) -> Option<Vec<u8>> {
        match sent.strip_prefix(Self::HELLO)? {
            [] => Some(Self::MET.into()),
            rest if rest == Self::TRACK => Some([Self::MET, b"+OK\r\n"].concat()),
            _ => None,
        }
    }

    pub fn dials(&self) -> usize {
        let all = self.0.log().into_iter();
        all.filter(|what| *what == play::What::Connect).count()
    }

    /// until this is under way on the first connection
    #[dope_fiber::fiber]
    pub async fn wait(&self, what: play::What) {
        while !self.0.at(1).is_flying(what) {
            dope_fiber::time::sleep(Self::TURN).await;
        }
    }

    /// the first connection is opened, and nothing is asked on it yet
    #[dope_fiber::fiber]
    pub async fn open(&self) {
        self.wait(play::What::Connect).await;
        self.0.at(1).done(play::What::Connect);
        let answer = Self::meet(&self.sent().await).expect("an opening");
        self.say(&answer, 99).await;
    }

    /// all that goes out on it next
    #[dope_fiber::fiber]
    pub async fn sent(&self) -> Vec<u8> {
        self.wait(play::What::Send).await;
        self.0.at(1).sent(usize::MAX)
    }

    /// takes at least so many bytes of what goes out on it, and says how many it were
    #[dope_fiber::fiber]
    pub async fn take(&self, least: usize) -> usize {
        let mut sent = 0;
        while sent < least {
            self.wait(play::What::Send).await;
            sent += self.0.at(1).sent(16_000).len();
        }
        sent
    }

    /// says this on it, so many bytes at a time, and waits until all of it was heard
    #[dope_fiber::fiber]
    pub async fn say(&self, bytes: &[u8], chunk: usize) {
        for part in bytes.chunks(chunk) {
            while self.0.at(1).room() < part.len() {
                dope_fiber::time::sleep(Self::TURN).await;
            }
            self.0.at(1).bytes(part);
        }
        dope_fiber::time::sleep(Self::TURN * 3).await;
    }

    /// takes what is still under way on it, until there is another one
    #[dope_fiber::fiber]
    pub async fn again(&self) {
        while self.dials() == 1 {
            if self.0.at(1).is_flying(play::What::Send) {
                self.0.at(1).sent(usize::MAX);
            }
            dope_fiber::time::sleep(Self::TURN).await;
        }
    }

    fn step<'a>(
        &'a self,
        send: &'a [u8],
        reply: &'a [u8],
        chunk: usize,
        is_last: bool,
    ) -> Exchange<'a> {
        Exchange {
            peer: self,
            send: (!send.is_empty()).then_some(send),
            reply,
            chunk,
            end: None,
            is_last,
        }
    }

    pub fn reply<'a>(
        &'a self,
        send: &'a [u8],
        reply: &'a [u8],
        chunk: usize,
    ) -> impl dope_fiber::Op<Output = ()> {
        self.step(send, reply, chunk, false)
    }

    pub fn last<'a>(
        &'a self,
        send: &'a [u8],
        reply: &'a [u8],
        chunk: usize,
    ) -> impl dope_fiber::Op<Output = ()> {
        self.step(send, reply, chunk, true)
    }
}

impl dope_fiber::Op for Exchange<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope::timer::Span;
        let this = self.get_mut();
        let net = &this.peer.0;
        let now = turn.now();
        let end = this.end.get_or_insert_with(|| now.after(Span::ms(10_000)));
        assert!(!end.is_past(now), "stuck with {:?}", net.log());
        let next = net.at(2);
        let is_next = next.is_flying(play::What::Connect) || next.is_flying(play::What::Recv);
        let at = net.at(if is_next { 2 } else { 1 });
        if at.is_flying(play::What::Connect) {
            at.done(play::What::Connect);
            this.peer.1.set(false);
        }
        if let Some(bytes) = this.send {
            let sent = if at.is_flying(play::What::Send) {
                at.sent(usize::MAX)
            } else {
                at.got()
            };
            let is_met = this.peer.1.replace(this.peer.1.get() || !sent.is_empty());
            if !is_met && let Some(answer) = Peer::meet(&sent) {
                at.bytes(&answer);
            } else if !sent.is_empty() {
                assert_eq!(sent, bytes);
                this.send = None;
            }
        } else if this.reply.is_empty() && !this.is_last {
            return task::Poll::Ready(());
        } else if at.room() != 0 {
            let n = this.reply.len().min(this.chunk).min(at.room());
            let (head, tail) = this.reply.split_at(n);
            at.bytes(head);
            this.reply = tail;
            if n == 0 {
                this.is_last = false;
            }
        }
        turn.by(now.after(Span::ZERO));
        task::Poll::Pending
    }
}
