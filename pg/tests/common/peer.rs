use crate::common;
use dope_test::play;
use std::{pin, task};

/// waits for the bytes of a step, then says its reply
pub struct Peer {
    pub net: play::Net,
    script: play::Script,
    pub chunk: usize,
    pub eof: bool,
}

impl Peer {
    pub fn new(chunk: usize) -> Self {
        Self::on(play::Net::new(), 1, chunk)
    }

    pub fn on(net: play::Net, slot: u32, chunk: usize) -> Self {
        Self {
            script: play::Script::new(&net, slot),
            net,
            chunk,
            eof: false,
        }
    }

    pub fn open(chunk: usize) -> Self {
        let mut peer = Self::new(chunk);
        peer.start();
        peer
    }

    /// a login, and `Item` prepared
    pub fn start(&mut self) {
        use crate::common::wire::{HELLO, READY};
        self.step(HELLO, READY);
        self.prepare();
    }

    pub fn prepare(&mut self) {
        use crate::common::wire::{PARSE, PARSED};
        self.parse(&PARSE.concat(), &PARSED.concat());
    }

    pub fn parse(&mut self, send: &[u8], reply: &[u8]) {
        use crate::common::wire::{LOCK, LOCKED};
        self.script
            .step([LOCK, send].concat(), [LOCKED, reply].concat());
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

    /// what `ask` comes to while the steps are gone through
    #[dope_fiber::fiber]
    pub async fn answers<F: dope_fiber::Op>(&mut self, ask: F) -> F::Output {
        (ask, self.drive()).join().await.0
    }

    #[dope_fiber::fiber]
    pub async fn read(&mut self, db: pg::Database<common::Item>) -> Result<Vec<String>, pg::Error> {
        let ask = common::Item::read().run(db).into_owned();
        self.answers(ask).await
    }

    #[dope_fiber::fiber]
    pub async fn put(&mut self, db: pg::Database<common::Item>) -> Result<u64, pg::Error> {
        let ask = common::Item::put().run(db).into_owned();
        self.answers(ask).await
    }

    /// until this question was answered in less than `SLOW`
    #[dope_fiber::fiber]
    pub async fn warm(&mut self, db: pg::Database<common::Item>, kind: common::Kind) {
        loop {
            use crate::common::wire::{KEPT, OK, ONE, PUT, SYNC};
            use dope::timer::Span;
            use pg::defaults::SLOW;
            use std::time::Instant;
            let (ask, answer) = match kind {
                common::Kind::Read => (common::Item::reads(1), OK),
                common::Kind::One => ([ONE, SYNC].concat(), OK),
                common::Kind::Put => (PUT.into(), KEPT),
                common::Kind::Long => (common::Item::longs("hi"), OK),
            };
            self.script.step(ask, answer);
            let start = Instant::now();
            let up = block! {
                match kind {
                    common::Kind::Read => common::Item::read().run(db).await.is_ok(),
                    common::Kind::One => common::Item::one().run(db).await.is_ok(),
                    common::Kind::Put => common::Item::put().run(db).await.is_ok(),
                    common::Kind::Long => common::Item::long("hi").run(db).await.is_ok(),
                }
            };
            assert!(self.answers(up).await);
            if Span::from(start.elapsed()) < SLOW {
                return;
            }
        }
    }

    /// what has come and belongs to no step
    pub fn rest(&mut self) -> Vec<u8> {
        self.script.rest()
    }

    pub fn is_sending(&self) -> bool {
        self.script.is_busy()
    }

    pub fn dials(&self) -> usize {
        use dope_test::play::What;
        let log = self.net.log();
        log.iter().filter(|&&w| w == What::Connect).count()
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
