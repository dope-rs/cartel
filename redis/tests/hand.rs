pub mod common;

use dope::{queue, timer, wake};
use dope_fiber::resource;
use dope_manifold::{chore, conn, desk, io::layer, worker};
use dope_test::play;
use o3::proof::region;
use std::{cell, convert, ops};

type Pool = <redis::Database as resource::Remote>::Pool;
type Link<'d> = <redis::Database as resource::Remote>::Link<'d, Host<'d>, (), ()>;
type End = Result<(), redis::Error>;

const SECOND: timer::Span = timer::Span::ms(1_000);

struct Host<'d>(desk::Desk<'d, Pool>);

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Pool> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Pool> {
        &mut self.0
    }
}

impl<'d> layer::Lend<'d, Pool, ()> for Host<'d> {
    fn side(&self) -> Option<convert::Infallible> {
        None
    }
}

#[derive(Clone, Copy)]
enum Order {
    Keep,
    Batch,
    Free,
}

struct Asker<'a> {
    order: &'a cell::Cell<Option<Order>>,
    ends: &'a cell::RefCell<Vec<End>>,
}

impl Asker<'_> {
    fn end(&self, fault: Option<redis::Fault>, done: desk::Busy<'_, '_, '_, Pool>) {
        use redis::{Batch, wire::Reply};
        let bytes = done.bytes();
        let end = match fault {
            Some(why) => Err(why.into()),
            None if bytes == b"+PONG\r\n" => redis::Command::<(), ()>::read(bytes),
            None => <&[redis::Command<(), ()>]>::read(&mut Reply::new(bytes)).map(drop),
        };
        self.ends.borrow_mut().push(end);
        done.end();
    }
}

impl<'d> chore::Chore<'d> for Asker<'_> {
    type Host = Host<'d>;
    type Work = desk::Wait<'d, Pool>;
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        wait: &mut Self::Work,
        Host(pool): &mut Host<'d>,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        use dope_manifold::desk::Look;
        match wait.look(pool) {
            Look::Idle(idle) => {
                type Query = <Pool as desk::Pool>::Query;
                let Some(order) = self.order.take() else {
                    return ops::ControlFlow::Continue(timer::Due::PAST);
                };
                let (idle, query) = match order {
                    Order::Keep => (idle.keep(()), Query::keep(64)),
                    Order::Batch => (idle, Query::batch(1, 64)),
                    Order::Free => {
                        idle.free(pool);
                        return ops::ControlFlow::Continue(timer::Due::PAST);
                    }
                };
                let mut note = idle.note(pool);
                let mut space = note.space();
                let mut out = space.lend().window();
                let end = if let Order::Keep = order {
                    use redis::command::ping;
                    ping().write(&mut out)
                } else {
                    use redis::command::publish;
                    let begin = redis::Command::raw::<()>("MULTI", ()).write(&mut out);
                    begin
                        .and_then(|()| publish("a", b"b").write(&mut out))
                        .and_then(|()| redis::Command::raw::<()>("EXEC", ()).write(&mut out))
                };
                end.expect("room");
                out.keep();
                note.ask(wake, query);
            }
            Look::Busy(_) => {}
            Look::Done(answer, done) => self.end(answer.as_ref().err().copied(), done),
        }
        ops::ControlFlow::Continue(timer::Due::PAST)
    }
}

/// what a lane goes through on a clock that the test turns
#[derive(Clone, Copy)]
enum Case {
    Held,
    Batch,
    Slow,
    Stalled,
}

struct Hand(play::Net, Case);

impl queue::Start<play::Engine> for Hand {
    type Store = (conn::Rooms, wake::Bell);
    type Bed<'d> = conn::Bed<'d, Link<'d>, worker::Zero>;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, play::Engine>,
        seed: region::Sprout<'d, ()>,
        (rooms, bell): &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use crate::common::{Peer, Play};
        use dope::random::{Domain, Salt, Seed};
        use dope_fiber::resource::Remote as _;
        use dope_manifold::{chore::Chores, worker::Worker};
        use dope_sys::socket::addr::Internet;
        use dope_test::{Clock, play::What};
        use redis::Config;
        use std::{net::SocketAddr, str::FromStr as _};
        let Self(net, case) = self;
        let Ok(config) = Config::from_str("redis://127.0.0.1");
        let own = redis::Database::open::<()>(&config);
        let own = own.expect("an address").own;
        let salt = Salt::from_seed(&Seed::from_bytes([7; 16]), Domain::new(*b"redishnd", 0));
        let groups = redis::Database::GROUPS.get() as usize;
        let (mut pool, door) = desk::Desk::open(seed, groups, salt, own);
        let peer = Internet::from(&SocketAddr::from(([127, 0, 0, 1], 6379)));
        let group = pool.group(0).expect("group");
        group.aim(&mut pool, &[peer], None);
        let mut host = Host(pool);
        let kinds = rooms.mount(bed, ring, door, &mut host).expect("lane");
        let mut work = Worker {
            ring,
            bell,
            kinds,
            host,
        };
        let (order, ends) = (cell::Cell::new(None), cell::RefCell::new(Vec::new()));
        let asker = Asker {
            order: &order,
            ends: &ends,
        };
        let mut front = Chores::new(asker, &mut work.host);
        let mut now = Clock::tick(1_000);
        let mut pass = |now| {
            for _ in 0..4 {
                if net.is_told() {
                    work.ring.enter(now, timer::Due::PAST);
                }
                assert!(work.step(now, &mut front).is_ok());
                work.ring.enter(now, timer::Due::PAST);
            }
        };
        let is_shut = || net.log().contains(&What::Close);
        let send = Play::batch(&[&Play::wire("PUBLISH", &["a", "b"])]);
        let done = b"+OK\r\n+QUEUED\r\n*1\r\n:0\r\n";
        order.set(Some(match case {
            Case::Held => Order::Keep,
            Case::Batch | Case::Slow | Case::Stalled => Order::Batch,
        }));
        pass(now);
        net.at(1).done(What::Connect);
        pass(now);
        assert_eq!(net.at(1).sent(99), Peer::HELLO);
        net.at(1).bytes(Peer::MET);
        pass(now);
        match case {
            Case::Held => {
                use cartel_core::defaults::IDLE;
                for (sent, answer, next) in [
                    (Play::PING, b"+PONG\r\n".as_slice(), Order::Batch),
                    (&send, done, Order::Free),
                ] {
                    assert_eq!(net.at(1).sent(99), sent);
                    net.at(1).bytes(answer);
                    pass(now);
                    assert_eq!(ends.take(), [Ok(())]);
                    now = Clock::end(Clock::end(now, IDLE), SECOND);
                    pass(now);
                    assert!(!is_shut(), "somebody holds this lane");
                    order.set(Some(next));
                    pass(now);
                }
                pass(Clock::end(Clock::end(now, IDLE), SECOND));
                assert!(is_shut(), "nobody holds it any more");
            }
            Case::Batch => {
                let refused = b"-NOAUTH a\r\n-NOAUTH b\r\n-NOAUTH c\r\n";
                for (answer, is_done) in [(done.as_slice(), true), (refused, false)] {
                    assert_eq!(net.at(1).sent(99), send);
                    net.at(1).bytes(answer);
                    order.set(Some(Order::Batch));
                    pass(now);
                    let ends = ends.take();
                    assert!(
                        matches!(ends[..], [Ok(())]) == is_done
                            && matches!(ends[..], [Err(redis::Error::Database(_))]) != is_done,
                        "{ends:?}"
                    );
                }
            }
            Case::Slow => {
                assert_eq!(net.at(1).sent(99), send);
                for _ in 0..11 {
                    now = Clock::end(now, SECOND);
                    pass(now);
                }
                assert!(ends.borrow().is_empty(), "a script may take its time");
                net.at(1).bytes(done);
                pass(now);
                assert_eq!(ends.take(), [Ok(())]);
            }
            Case::Stalled => {
                assert_eq!(net.at(1).sent(99), send);
                net.at(1).bytes(&done[..7]);
                pass(now);
                for _ in 0..9 {
                    now = Clock::end(now, SECOND);
                    pass(now);
                }
                assert!(ends.borrow().is_empty(), "it may still go on");
                pass(Clock::end(Clock::end(now, SECOND), SECOND));
                let late = redis::Error::Fault(redis::Fault::Late);
                assert_eq!(ends.take(), [Err(late)]);
            }
        }
    }
}

fn run(case: Case) {
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    let mut store = (
        conn::Rooms::new::<Link<'_>>(NonZeroU32::MIN).expect("rooms"),
        wake::Bell::new().expect("bell"),
    );
    let plan = Plan {
        entries: Depth::fixed::<32>(),
        returns: Depth::fixed::<64>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    let hand = Hand(play::Net::new(), case);
    queue::Ring::<play::Engine>::mount(&plan, &mut store, hand).expect("mount");
}

#[test]
fn held() {
    run(Case::Held);
}

#[test]
fn batch() {
    run(Case::Batch);
}

#[test]
fn slow() {
    run(Case::Slow);
}

#[test]
fn stalled() {
    run(Case::Stalled);
}
