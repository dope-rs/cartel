//! what a listener has of the connection on which his worker hears

pub mod common;

use crate::common::post;
use cartel_core::{defaults, feed};
use dope::timer;
use dope_fiber::{Service as _, ask, resource, time};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use dope_test::play;
use std::{marker, net, num, ops, pin, task};

type Feed = feed::Feed<post::Post>;

/// its server begins a channel with `+a`, ends it with `-a`, refuses it with `!a`; `.a` is a message, `?a` one too long
struct Link<'d, H, I, T> {
    line: Option<feed::Line<'d, post::Post>>,
    peer: Option<net::SocketAddr>,
    count: usize,
    host: marker::PhantomData<fn(&mut H, I, T)>,
}

impl<'d, H, I, T: layer::Client> io::Protocol<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Feed, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, Feed>;
    type Work = ();
    type Load = &'d [u8];
    type Error = feed::Unasked;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, from: io::Origin) -> Self {
        Self {
            line: None,
            peer: from.peer.map(|peer| peer.into_std()),
            count: 0,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, feed::Unasked> {
        let desk = host.desk();
        let line = self.line.get_or_insert_with(|| feed::Line::up(desk));
        while let Some(&mut [verb, letter]) = wire.input.take(2) {
            use crate::common::post::NAMES;
            let at = post::Post::place(letter);
            let (is_glob, text) = (at % 2 == 1, NAMES[at].as_bytes());
            use cartel_core::feed::Said;
            let said = match verb {
                b'.' => {
                    self.count += 1;
                    let (number, size) = (self.count, 10);
                    line.post(post::Post {
                        name: at,
                        number,
                        size,
                    });
                    continue;
                }
                b'?' => {
                    assert_eq!(line.most(), 1_000);
                    line.miss(is_glob, text);
                    continue;
                }
                b'!' => Said::Refused(at),
                _ => Said::Done {
                    is_on: verb == b'+',
                    name: Some((is_glob, text)),
                },
            };
            line.told(desk, hold, said)?;
        }
        line.serve(desk, hold, wire.seen.wake());
        while let Some(word) = line.word() {
            let verb = if word.is_on { b'+' } else { b'-' };
            let text = [verb, word.name().text[0]];
            if wire.out.space().put(&text).is_err() {
                use dope_manifold::io::Step;
                return Ok(Step::Room.into());
            }
            word.sent();
        }
        Ok(line.rest(!wire.input.is_empty()).into())
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        match &self.line {
            Some(line) if !line.is_late() => ops::ControlFlow::Continue(()),
            _ => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, _: &mut H, _: io::Cause<feed::Unasked>) {
        if let Some(line) = self.line {
            line.end::<H::Log>(self.peer, desk::Miss::Lost.into());
        }
    }
}

impl<'d, H, I, T: layer::Client> layer::Secure<'d, T::Side> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Feed, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, H, I, T: layer::Client> desk::Carry<'d, Feed> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Feed, T, I>,
{
    fn blame(_: io::Cause<&feed::Unasked>) -> post::Fault {
        desk::Miss::Lost.into()
    }
}

impl<'d, H, I, T: layer::Client> conn::Kind<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, Feed, T, I>,
{
    type Protocol = T::Wire<'d, Feed, Self>;
    type Intake = conn::Own<1>;
    type Door = desk::Dial<'d, Feed, I>;
    type Pace = defaults::Pace;
    const BESIDE: bool = true;
}

#[derive(Clone, Copy)]
struct Listen(ask::Handle<Feed>);

impl From<ask::Handle<Feed>> for Listen {
    fn from(handle: ask::Handle<Feed>) -> Self {
        Self(handle)
    }
}

impl resource::Remote for Listen {
    type Config = ();
    type Error = dope::Parse;
    type Pool = Feed;
    type Link<'d, H, I, T: layer::Client> = Link<'d, H, I, T>;

    fn most((): &()) -> Option<num::NonZeroU32> {
        None
    }

    fn open<T: layer::Client>((): &()) -> Result<resource::Address<Feed, T>, dope::Parse> {
        use cartel_core::feed::Own;
        use dope_dns::Target;
        let peer = net::SocketAddr::from(([127, 0, 0, 1], 1));
        Ok(resource::Address {
            peer: Target::Peer((&peer).into()),
            tls: None,
            own: Own::new(()),
        })
    }
}

/// the other end of the wire, goes through its steps
struct Peer {
    net: play::Net,
    script: play::Script,
}

struct Steps<'a>(&'a mut play::Script);

impl dope_fiber::Op for Steps<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        if self.get_mut().0.turn::<true>(turn.now(), 1).is_break() {
            return task::Poll::Ready(());
        }
        use dope::timer::Due;
        turn.by(Due::PAST);
        task::Poll::Pending
    }
}

impl Peer {
    /// what `ask` comes to while the peer hears `word` and says `answer`
    #[dope_fiber::fiber]
    async fn says<F: dope_fiber::Op>(&mut self, (word, answer): (&str, &str), ask: F) -> F::Output {
        self.script.step(word, answer);
        (ask, Steps(&mut self.script)).join().await.0
    }

    /// what the peer says of itself lies on the wire: nothing but its own bell wakes a listener
    fn tells(&self, text: &str) {
        self.net.at(1).say(text.as_bytes());
    }

    /// refuses the next dial
    #[dope_fiber::fiber]
    async fn refuses(&self) {
        while !self.net.at(1).is_flying(play::What::Connect) {
            time::sleep(timer::Span::ms(1)).await;
        }
        // any number of the system does
        self.net.at(1).fail(play::What::Connect, 111);
    }

    fn dials(&self) -> usize {
        let log = self.net.log();
        log.iter()
            .filter(|&&what| what == play::What::Connect)
            .count()
    }
}

fn gap<T>(gap: feed::Gap<usize>) -> Result<T, post::Error> {
    Err(post::Error::Gap(gap))
}

fn missed<T>(count: u64) -> Result<T, post::Error> {
    use std::num::NonZeroU64;
    gap(feed::Gap::Missed(NonZeroU64::new(count).expect("some")))
}

/// the number of the next message
#[dope_fiber::fiber]
async fn heard(ear: &mut feed::Ear<post::Post>) -> Result<usize, post::Error> {
    Ok(ear.hear().await?.number)
}

struct Talk(Peer);

const HOUR: timer::Span = timer::Span::ms(3_600_000);
/// more than the first pause before a dial, and less than the second
const SHORT: timer::Span = timer::Span::ms(200);

impl Talk {
    #[dope_fiber::fiber]
    async fn hears(&mut self, to: ask::Handle<Feed>) -> Result<feed::Ear<post::Post>, post::Error> {
        let peer = &mut self.0;
        let open = feed::Ear::open(to, 1_000, post::Post::at(0));
        let mut ear = peer.says(("+a", "+a"), open).await?;
        // a message costs 256 bytes beside its own ten: room for two of them, and for one
        let mut two = feed::Ear::open(to, 2 * 266, post::Post::at(0)).await?;
        let mut one = feed::Ear::open(to, 266, post::Post::at(0)).await?;
        ear.join(post::Post::at(0)).await?;
        peer.says(("+c", "+c"), ear.join(post::Post::at(2))).await?;
        for (said, want) in [(".a", 1), (".c", 2), (".a", 3), (".a", 4)] {
            peer.tells(said);
            assert_eq!(heard(&mut ear).await, Ok(want));
        }
        for (other, gone, left) in [(&mut two, 1, &[3, 4][..]), (&mut one, 2, &[4])] {
            assert_eq!(heard(other).await, missed(gone));
            for left in left {
                assert_eq!(heard(other).await, Ok(*left));
            }
        }
        peer.tells("?a");
        assert_eq!(heard(&mut ear).await, missed(1));
        peer.says(("-c", "-c"), ear.leave(post::Post::at(2)))
            .await?;
        ear.leave(post::Post::at(2)).await?;
        let refused = peer.says(("+b", "!b"), ear.join(post::Post::at(1))).await;
        assert_eq!(refused, gap(feed::Gap::Refused(1)));
        // one who waits holds up nobody
        peer.script.step("+b+c+d", "+b");
        let opens = [1, 2, 3].map(|at| feed::Ear::open(to, 0, post::Post::at(at)).timeout(SHORT));
        let opened = peer.says(("", "+c"), opens.join()).await;
        let opened = opened.filter_map(Result::ok).collect::<Vec<_>>();
        assert_eq!(opened.len(), 2);
        // who has gone is told to the server, before its answer to him and behind it
        peer.script.step("", "+d");
        peer.says(("-d", "-d"), time::sleep(SHORT)).await;
        drop(opened);
        peer.says(("-b-c", "-b-c"), time::sleep(SHORT)).await;
        Ok(ear)
    }

    #[dope_fiber::fiber]
    async fn loses(&mut self, mut ear: feed::Ear<post::Post>) -> Result<(), post::Error> {
        use cartel_core::defaults::MESSAGE;
        let peer = &mut self.0;
        // silence is no fault as long as somebody listens, and a line that stood is dialled at once when it falls
        for dials in 1..3 {
            time::sleep(HOUR).await;
            assert_eq!(peer.dials(), dials);
            peer.net.at(1).bytes(b"");
            assert_eq!(heard(&mut ear).await, gap(feed::Gap::Lost));
            let again = heard(&mut ear).timeout(SHORT);
            assert_eq!(peer.says(("+a", "+a"), again).await, gap(feed::Gap::Lost));
        }
        // but it is one if a word stands without an answer: he who leaves has left, he who joins has not joined
        peer.says(("+c", "+c"), ear.join(post::Post::at(2))).await?;
        peer.says(("-c", ""), ear.leave(post::Post::at(2))).await?;
        assert_eq!(heard(&mut ear).await, gap(feed::Gap::Lost));
        peer.refuses().await;
        let again = peer.says(("+a", "+a"), heard(&mut ear)).await;
        assert_eq!(again, gap(feed::Gap::Lost));
        let mute = peer.says(("+d", ""), ear.join(post::Post::at(3))).await;
        assert_eq!(mute, Err(post::Fault::from(desk::Miss::Lost).into()));
        // or if half of one was said
        let limit = timer::Span::ms(MESSAGE.get() + 500);
        peer.says(("+a", "+a."), time::sleep(limit)).await;
        assert_eq!(heard(&mut ear).await, gap(feed::Gap::Lost));
        peer.says(("+a", "!"), time::sleep(SHORT)).await;
        peer.tells("a");
        assert_eq!(heard(&mut ear).await, gap(feed::Gap::Refused(0)));
        // with the last channel the connection is let go
        assert_eq!(peer.dials(), 7);
        peer.says(("", ""), time::sleep(HOUR)).await;
        assert_eq!(peer.dials(), 7);
        Ok(())
    }
}

#[dope_fiber::service]
impl Talk {
    async fn serve(&mut self, listen: Listen) -> Result<(), post::Error> {
        // a day of the played clock: who waits longer waits for ever
        const DAY: timer::Span = timer::Span::ms(24 * HOUR.get());
        let ear = self.hears(listen.0).timeout(DAY).await?;
        self.loses(ear).timeout(DAY).await
    }
}

#[test]
fn talk() {
    use dope_test::{Told, play::Engine};
    let net = play::Net::new();
    let script = play::Script::new(&net, 1);
    let talk = Talk(Peer { net, script });
    let end = talk.run::<Engine, Told, 8>(&());
    assert_eq!(end.expect("a worker"), Ok(()));
    let told = Told::said();
    for (said, count) in [("its listeners are told", 5), ("answers again", 1)] {
        let lines = told.iter().filter(|line| line.ends_with(said));
        assert_eq!(lines.count(), count, "{said}: {told:?}");
    }
}
