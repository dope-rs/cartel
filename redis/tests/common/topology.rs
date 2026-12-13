use cartel_redis::client::ops::scripts;
use cartel_redis::protocol::parser::storage;
use dope_fiber::{
    session::Drive,
    task::{Fiber, PollFn, Task},
};
use o3::base::time::Positive;
use std::{convert::Infallible, fmt::Debug, iter, net, pin::Pin, time::Duration};

use crate::common::session::{CAPACITIES, held::Socket as _};
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    Bytes, client,
    client::settings::{
        Builder, Capacities, Config, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM, Error,
    },
    client::{conn::Connection, plan},
    value::reply::Failure,
};
use dope::{
    core::{
        client::provider::{Bind as _, Setup as _},
        driver::{
            life::{creation::Cause, domain::Place},
            route::{Id, KeyTag},
            schedule::clock::timer::{Alarm, Timer},
        },
        executor::{
            Build as _, drive,
            session::{self, PROPAGATE},
        },
    },
    manifold::{
        self,
        app::env,
        client::conn::engine,
        network::wire::Identity,
        service::{self, discover, sync},
        timing::Throughput,
    },
    net::tcp::Tcp,
};
use dope_test::{
    harness::{GUARD, peer},
    reclaim::{self, Events, Reports},
};

type Env = env::Bundle<Tcp, Identity, Throughput>;
type Session<'port, 'parser, 'd, I = Infallible, const EXPECTED: i64 = 0, const COUNT: usize = 0> =
    frame::Plan<I, EXPECTED, COUNT, &'port cartel_redis::Port<'parser, 'd>>;
type Pool<'d> = service::Pool<
    'd,
    KeyTag<0>,
    Tcp,
    sync::Replace,
    net::SocketAddr,
    16,
    discover::Silent<{ u32::MAX as usize }>,
>;
type Runtime<'app, 'env, 'port, 'd, S> = session::App<
    'app,
    'env,
    'd,
    engine::Machine<'port, 'd, engine::Bundle<KeyTag<0>, S, Pool<'d>, Env>>,
    Reports<1>,
>;

pub struct Prepared<Init = frame::Plan>(pub Config, pub net::SocketAddr, pub Init);

impl<I: scripts::Initial + Unpin, const EXPECTED: i64, const COUNT: usize>
    Prepared<frame::Plan<I, EXPECTED, COUNT>>
{
    pub fn try_node<const N: usize>(
        self,
    ) -> Result<client::Node<0, Env, frame::Plan<I, EXPECTED, COUNT>, N>, plan::Error> {
        let Self(config, address, init) = self;
        let endpoint = service::Endpoint::new(address, address);
        client::Node::new(
            config,
            service::Snapshot::from_one(service::Revision::new(1), endpoint),
            DEFAULT_BACKOFF,
            DEFAULT_BACKOFF_MAXIMUM,
            init,
        )
    }

    pub fn try_run<'env, E>(
        self,
        test: impl 'env
        + for<'app, 'port, 'parser, 'd> FnOnce(
            &mut Runtime<'app, 'env, 'port, 'd, Session<'port, 'parser, 'd, I, EXPECTED, COUNT>>,
            client::Redis<'app, 'parser, 'd, Session<'port, 'parser, 'd, I, EXPECTED, COUNT>>,
            Timer<'d>,
        ),
    ) -> Result<Events, ReplyError<E>>
    where
        I: 'env,
    {
        let node = self.try_node().map_err(ReplyError::Topology)?;
        let layout = node
            .config()
            .map_err(plan::Error::Connector)
            .map_err(ReplyError::Topology)?;
        let mut reports = Reports::new(layout, [Id::fixed::<0>()]);
        let mut place = Place::default();
        let result = match ().try_build(layout, &mut place) {
            Err(error) => Err(format!("{:?}", Cause::<Infallible>::Create(error.kind()))),
            Ok(native) => native
                .run(
                    (),
                    (node, test),
                    |(node, test), _, core, domains, seed| {
                        let (_, route) = seed.split().1.split();
                        let mut parser = storage::Storage::default();
                        let (port, pending) = node
                            .prepare(&mut parser, core.driver(), route.rank::<0>())
                            .map_err(manifold::BuildError::Factory)?;
                        let host = port.bind((pending, domains), core.driver())?;
                        let timer = core.driver().driver_ref().timer();
                        Ok::<_, manifold::BuildError<plan::Error>>(PROPAGATE.run(
                            core,
                            host,
                            GUARD,
                            |app| {
                                let redis = app.root_client();
                                test(app, redis, timer);
                            },
                        ))
                    },
                    &mut reports,
                )
                .map_err(|error| format!("{:?}", Cause::Domain(error.cause()))),
        };
        assert!(matches!(result, Ok(Ok(Ok(())))), "Redis session {result:?}");
        reports
            .into_events()
            .map(Events)
            .map_err(ReplyError::Reclaim)
    }
}

#[derive(Debug)]
pub enum ReplyError<E = peer::Error> {
    Spawn(peer::Spawn),
    Config(Error),
    Topology(plan::Error),
    Reclaim(reclaim::Error),
    Peer(E),
    Finish(peer::Finish),
}

impl<E> From<peer::Spawn> for ReplyError<E> {
    fn from(cause: peer::Spawn) -> Self {
        Self::Spawn(cause)
    }
}

impl<E> ReplyError<E> {
    pub(crate) fn finish(server: peer::AcceptScript<'_, Result<(), E>>) -> Result<(), Self> {
        server.finish().map_err(Self::Finish)?.map_err(Self::Peer)
    }
}

type FailureCase<'a> = (&'a [&'a [u8]], &'a [u8], &'a [u8]);

impl Prepared {
    pub fn lease<'app, 's: 'app, 'd: 's, B>(
        runtime: &mut impl Drive<'d>,
        redis: client::Redis<'app, 's, 'd, B>,
    ) -> Result<Connection<'app, 's, 'd, B, 0>, drive::Error> {
        let lease = runtime.drive((), redis.connection())?;
        Ok(Self::ok(lease.map_err(Failure::Control)))
    }

    pub fn saturated<'d, F: Fiber<'d>>(
        runtime: &mut impl Drive<'d>,
        mut task: Pin<&mut Task<F>>,
        alarms: &mut Vec<Alarm<'d>>,
    ) -> Result<F::Output, drive::Error> {
        runtime.drive(
            (),
            PollFn::new(|context| {
                let timer = context.driver().driver_ref().timer();
                alarms.extend(iter::from_fn(|| timer.try_alarm().ok()));
                let poll = context.poll(task.as_mut());
                if poll.is_ready() {
                    let alarm = timer.try_alarm();
                    assert!(alarm.is_ok(), "completion releases timer");
                    alarms.extend(alarm);
                }
                poll
            }),
        )
    }

    #[track_caller]
    pub fn ok<'d, T>(result: Result<T, Failure<cartel_redis::Error<'d>, Bytes<'_, 'd>>>) -> T {
        assert!(
            result.is_ok(),
            "Redis reply {:?}",
            result.as_ref().err().map(Failure::diagnostic)
        );
        let Ok(value) = result else {
            unreachable!("reply")
        };
        value
    }

    #[track_caller]
    pub fn members<I: ExactSizeIterator, const N: usize>(mut iter: I, expected: [I::Item; N])
    where
        I::Item: Debug + PartialEq,
    {
        for (index, member) in expected.into_iter().enumerate() {
            let left = N - index;
            assert_eq!(iter.len(), left);
            assert_eq!(iter.size_hint(), (left, Some(left)));
            assert_eq!(iter.next(), Some(member));
        }
        for _ in 0..2 {
            assert_eq!(iter.len(), 0);
            assert_eq!(iter.size_hint(), (0, Some(0)));
            assert_eq!(iter.next(), None);
        }
    }

    pub fn isolated<'a, const HALF_CLOSE: bool>(
        config: Builder,
        cases: &[FailureCase<'a>],
        mut test: impl FnMut(FailureCase<'a>, Self) -> Result<Events, ReplyError>,
    ) -> Result<(), ReplyError> {
        let config = Self::config(config)?;
        peer::AcceptScript::with(
            |peer| {
                for &(_, wire, bytes) in cases {
                    let socket = peer.accept_in(Some(GUARD))?;
                    socket.replies(GUARD, &[(wire, bytes)])?;
                    if HALF_CLOSE {
                        socket.shutdown(net::Shutdown::Write)?;
                    }
                    assert_eq!(socket.read(&mut [0])?, 0);
                }
                Ok(())
            },
            |server| {
                let address = server.addr();
                for &case in cases {
                    test(case, Self(config, address, frame::Plan::new()))?.assert_empty();
                }
                ReplyError::finish(server)
            },
        )?
    }

    pub fn config<E>(builder: Builder) -> Result<Config, ReplyError<E>> {
        builder.build().map_err(ReplyError::Config)
    }

    pub fn session<E>(
        config: Config,
        server: peer::AcceptScript<'_, Result<(), E>>,
        test: impl for<'app, 'env, 'port, 'parser, 'd> FnOnce(
            &mut Runtime<'app, 'env, 'port, 'd, Session<'port, 'parser, 'd>>,
            client::Redis<'app, 'parser, 'd, Session<'port, 'parser, 'd>>,
            Timer<'d>,
        ),
    ) -> Result<Events, ReplyError<E>> {
        let events = Self(config, server.addr(), frame::Plan::new()).try_run(test)?;
        ReplyError::finish(server)?;
        Ok(events)
    }

    pub fn replies(
        inflight: usize,
        script: &[(&[u8], &[u8])],
        run: impl for<'app, 'env, 'port, 'parser, 'd> FnOnce(
            &mut Runtime<'app, 'env, 'port, 'd, Session<'port, 'parser, 'd>>,
            client::Redis<'app, 'parser, 'd, Session<'port, 'parser, 'd>>,
        ),
    ) -> Result<(), ReplyError> {
        let config = Self::config(Self::commands(inflight))?;
        peer::AcceptScript::with(
            |peer| peer.accept()?.replies(Duration::from_secs(1), script),
            |server| {
                Self::session(config, server, |runtime, redis, _| {
                    let ready = runtime.drive((), redis.wait_active());
                    assert!(
                        matches!(ready, Ok(Ok(()))),
                        "Redis readiness {:?}",
                        ready
                            .as_ref()
                            .map(|reply| reply.as_ref().map_err(|e| e.diagnostic()))
                    );
                    run(runtime, redis);
                })
            },
        )?
        .map(drop)
    }

    pub fn commands(inflight: usize) -> Builder {
        Builder::new(Capacities {
            inflight,
            admission_waiters: 1,
            response_values: 8,
            response_frame_values: 8,
            ..CAPACITIES
        })
        .window(Positive::from_secs::<1>())
    }
}
