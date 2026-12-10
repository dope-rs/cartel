use crate::common::{external::runtime::Operation, postgres::retire};
use cartel_pg::api::Client;
use cartel_pg::api::ExtractAll;
use cartel_pg::api::ExtractFirst;
use cartel_pg::api::results::Row;
use dope::core::platform::thread;
use dope::runtime::process;
use std::mem::MaybeUninit;
use std::{
    net::{SocketAddr, TcpListener},
    num::NonZero,
    pin::pin,
    task::Poll,
    time::Duration,
};

use cartel_pg::{port, port::config, reply, schema::TypedQuery as _};
use common::wire::checked::{Database, TextQuery};
use common::{port::*, topology};
use dope::core::executor::task::{Join, PollFn, Task};
use dope::{
    core::driver::schedule::LIMIT,
    manifold::network::conn::event::ConnectError,
    manifold::{client::attempt::ConnectFault, timing::Throughput},
};
use dope_test::{
    fibers,
    harness::{GUARD, peer::AcceptScript},
};
use o3::base::time::Positive;

use crate::common::postgres::{
    self, Error, Frame, PendingGroup, SELECT_ONE_IDLE,
    accept::Listener as _,
    group::COMMAND_ERROR,
    read_empty,
    startup::{self, Stream as _},
};
use dope_test::harness::peer;

pub mod common;

#[test]
fn keeps_healthy_connection() -> Result<(), topology::Failure> {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let (result, peer) = thread::Join::scope(
        move || {
            let listener = peer::TcpAcceptor::try_adopt(listener.into())?;
            let first = listener.try_start(Some(GUARD), None)?;
            first.read_wait(Some(GUARD))?;
            let second = listener.try_start(Some(GUARD), None)?;
            drop(listener);
            drop(second);
            first.recover()
        },
        process::STACK,
        |join| {
            let mut capacity = Queries::REPLY_CAPACITY;
            capacity.connections = 2;
            let plan = try_plan::<Empty>(capacity).expect("two connection capacity");
            let result = topology::try_run(plan, addr, (1, 1_000), Throughput, |runtime| {
                let client = runtime.root_client();
                let check = dope_fiber::fiber!('_ => async move {
                    let wait = |live| {
                        fibers::TEST.within(PollFn::new(move |context| {
                            if client.live_count() == live && (live == 0 || client.is_failed()) {
                                Poll::Ready(())
                            } else {
                                context.wake();
                                Poll::Pending
                            }
                        }))
                    };
                    let refused = |result| assert!(matches!(
                        result,
                        Err(reply::Error::Open(reply::Open::Transport {
                            cause: ConnectFault::Transport(ConnectError::Connect(errno)),
                            ..
                        })) if errno.is_refused()
                    ));
                    wait(1).await.expect("pool timer")
                        .expect("one healthy connection and one refused reconnect");
                    refused(client.wait_ready().await);
                    client.command("SELECT 1").await.expect("healthy connection");
                    wait(0).await.expect("pool timer").expect("all connections closed");
                    refused(client.command("SELECT 1").await);
                });
                runtime.drive((), check).expect("pool driver");
            });
            (result, join.finish())
        },
    )
    .expect("PostgreSQL peer start and join");
    result?;
    peer.expect("partial pool");
    Ok(())
}

#[test]
fn reconnects_stalled_input() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |listener| {
            let socket = listener.session()?;
            read_empty(&socket, b'S')?;
            let notice = Frame::new(b'N', b"SNOTICE\0VNOTICE\0C00000\0Mpartial\0\0").encode();
            socket.write_all(&[SELECT_ONE_IDLE.as_slice(), &notice[..8]].concat())?;
            socket.read_closed()?;
            let socket = listener.try_start(None, None)?;
            socket.recover()?;
            socket.read_closed()
        },
        |server| {
            let config: config::Config =
                config::Config::with_window(Queries::REPLY_CAPACITY, Positive::from_secs::<2>())
                    .expect("PostgreSQL admission deadline");
            let plan =
                port::Port::<Empty>::plan(Queries::try_config().expect("database config"), config);
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                retire::ShortIdle,
                |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive((), client.migrate(["SELECT 1"; 2]))
                        .expect("reconnect driver")
                        .expect("both commands completed");
                },
            )?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("spawn PostgreSQL peer")
}

#[test]
fn rejects_unsolicited_tail() -> Result<(), topology::Failure> {
    for limited in [false, true] {
        let mut capacity = Queries::REPLY_CAPACITY;
        capacity.inflight = 1;
        let config: config::Config =
            config::Config::with_window(capacity, Positive::from_millis::<100>())
                .expect("PostgreSQL admission deadline");
        AcceptScript::with(
            |peer| {
                let socket = peer.try_start(None, None)?;
                read_empty(&socket, b'S')?;
                let (prefix, tail) = SELECT_ONE_IDLE.split_at(8);
                socket.write_all(&[SELECT_ONE_IDLE.as_slice(), prefix].concat())?;
                match read_empty(&socket, b'S') {
                    Ok(()) => socket.write_all(tail).map_err(Error::Io),
                    Err(Error::Io(peer::Error::UnexpectedEof)) => Ok(()),
                    Err(error) => Err(error),
                }
            },
            |server| {
                let plan = port::Port::<Empty>::plan(Queries::try_config().expect("database config"), config);
                topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut first = pin!(Task::new(client.command("SELECT 1")));
                    let mut second = pin!(Task::new(client.command("SELECT 1")));
                    runtime.drive((), PollFn::admitted(|admit| {
                        let (first, context) = admit.poll(first.as_mut());
                        assert!(first.is_pending());
                        if limited {
                            assert!(matches!(
                                context.try_poll(second.as_mut()),
                                dope::core::executor::task::context::PollResult::Polled(Poll::Pending)
                            ));
                        }
                        Poll::Ready(())
                    })).expect("both commands polled before responses");
                    assert!(matches!(runtime.drive((), first.as_mut()), Ok(Ok(()))));
                    fibers::TEST
                        .try_pause(runtime, Duration::from_millis(20))
                        .expect("process unsolicited partial response");
                    assert!(
                        matches!(
                            runtime.drive((), second.as_mut()),
                            Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                                if timeout.phase() == cartel_pg::RequestPhase::Admission
                        ),
                        "an unsolicited partial response must not admit the next request; limited={limited}"
                    );
                })?;
                server.finish()?.map_err(topology::Failure::from)
},
        )
        .expect("spawn PostgreSQL peer")?;
    }
    Ok(())
}

#[test]
fn resumes_pinned_request() -> Result<(), topology::Failure> {
    use dope::core::driver::route::table::conn::Capacity;
    use postgres::{
        retire,
        startup::{self, Request},
    };

    let plan =
        try_plan::<port::Configured<Empty>>(Queries::REPLY_CAPACITY).expect("PostgreSQL capacity");
    let peer = topology::Peer::try_bind(Capacity::fixed::<1>()).expect("peer listener");
    peer.try_run(plan, Duration::from_secs(1), |runtime| {
        let peer = runtime.inspect().listener().handle();
        let client = runtime.client(topology::App::connector);
        let mut io = fibers::TEST
            .try_run(runtime, Request::try_accept(peer, startup::IDLE))
            .expect("startup driver")
            .ok()
            .expect("peer handshake");
        let exchange = Request::Sync.try_reply(&mut io, retire::ASYNCHRONOUS_PARTIAL[0].0);
        let (tx, sent) = fibers::TEST
            .try_run(runtime, Join::new(client.begin(), exchange))
            .expect("begin driver");
        assert!(sent.is_ok());
        let tx = tx.expect("transaction");
        for (index, (_, tail)) in retire::ASYNCHRONOUS_PARTIAL.into_iter().enumerate() {
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(20))
                .expect("process asynchronous prefix");
            let mut command = pin!(Task::new(Client::from(&tx).command("SELECT 1")));
            assert!(matches!(
                runtime.drive((), fibers::TEST.poll_once(command.as_mut())),
                Ok(None)
            ));
            assert!(matches!(
                fibers::TEST.try_run(runtime, io.write_all(tail)),
                Ok(Ok(()))
            ));
            let response = retire::ASYNCHRONOUS_PARTIAL
                .get(index + 1)
                .map_or(retire::TRANSACTION_SELECT, |(prefix, _)| *prefix);
            let exchange = Request::Sync.try_reply(&mut io, response);
            let (result, sent) = fibers::TEST
                .try_run(runtime, Join::new(command.as_mut(), exchange))
                .expect("pinned SELECT driver");
            assert!(matches!((result, sent), (Ok(()), Ok(()))));
        }
        let notice = runtime
            .drive((), client.next())
            .expect("notification driver")
            .expect("asynchronous notification");
        assert_eq!(
            (notice.pid(), notice.channel(), notice.payload()),
            (7, "partial", "ready")
        );
        let exchange = Request::Sync.try_reply(&mut io, retire::COMMITTED);
        let (result, sent) = fibers::TEST
            .try_run(runtime, Join::new(tx.commit(), exchange))
            .expect("commit driver");
        assert!(matches!((result, sent), (Ok(()), Ok(()))));
    })
}

#[test]
fn keeps_pipelined_request() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |peer| {
            let socket = peer.session()?;
            read_empty(&socket, b'S')?;
            let failed = Frame::new(b'E', COMMAND_ERROR).encode();
            socket.write_all(&failed[..8])?;
            read_empty(&socket, b'S')?;
            let complete = Frame::new(b'C', b"SELECT 2\0").encode();
            socket.write_all(
                &[
                    &failed[8..],
                    startup::IDLE,
                    complete.as_slice(),
                    startup::IDLE,
                ]
                .concat(),
            )?;
            socket.read_closed()
        },
        |server| {
            let plan = try_plan::<Empty>(Queries::REPLY_CAPACITY).expect("PostgreSQL capacity");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                assert!(matches!(
                    runtime.drive((), fibers::TEST.poll_once(client.command("SELECT 1"))),
                    Ok(None)
                ));
                fibers::TEST
                    .try_pause(runtime, Duration::from_millis(20))
                    .expect("process detached partial response");
                assert!(matches!(
                    runtime.drive((), client.command("SELECT 2")),
                    Ok(Ok(()))
                ));
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("spawn PostgreSQL peer")
}

#[test]
fn pending_ready_settles() -> Result<(), topology::Failure> {
    const COMMANDS: usize = LIMIT + 1;
    const CAPACITY: usize = COMMANDS + 4;
    AcceptScript::with(
        |listener| listener.group_settle(),
        |server| {
            let mut capacity = Database::CAPACITY;
            capacity.inflight = CAPACITY;
            capacity.admission_waiters = 2;
            capacity.requests.frames = CAPACITY;
            capacity.requests.frame_bytes = 16_384;
            capacity.responses.items = CAPACITY;
            capacity.responses.frame_bytes = 128;
            let config: config::Config = config::Config::new(capacity)
                .and_then(|config| {
                    config.with_groups(config::Groups {
                        active: NonZero::<usize>::MIN,
                        records: NonZero::new(2).expect("diagnostic records"),
                        bytes: NonZero::new(128).expect("diagnostic bytes"),
                    })
                })
                .expect("group configuration");
            let plan =
                port::Port::<Database>::plan(Queries::try_config().expect("credentials"), config);
            let result =
                topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime)?;
                    let tx = runtime.drive((), client.begin())??;
                    let out = &mut MaybeUninit::uninit();
                    let retire = dope_fiber::fiber!('_ => async move {
                        let group = Client::from(&tx)
                            .run_group::<TextQuery, _, _, COMMANDS>([(); COMMANDS], out);
                        PendingGroup::new(group).await;
                        drop(tx);
                    });
                    runtime.drive(Duration::from_secs(1), retire)?;
                    runtime.drive(Duration::from_secs(1), client.wait_ready())??;
                    runtime.drive((), client.command("SELECT 1"))??;
                    Ok::<_, Operation>(())
                })?;
            let peer = server.finish()?;
            assert!(
                result.is_ok() && peer.is_ok(),
                "group recovery: {result:?}; settlement peer: {peer:?}"
            );
            Ok(())
        },
    )
    .expect("settlement peer spawn")
}

#[test]
fn late_error_keeps_batch() -> Result<(), topology::Failure> {
    use cartel_core::reply::usage::{Capacity, Resource};
    use common::wire::checked::MixedRow;

    AcceptScript::with(
        |listener| {
            let stream = listener.accept_in(Some(Duration::from_secs(1)))?;
            stream.prepare()?;
            Database::begin(&stream)?;
            let row = Frame::new(b'D', b"\0\0").encode();
            stream.write_all(&row)?;
            stream.write_all(
                &Frame::batch([
                    Frame::new(b'C', b"SELECT 1\0"),
                    Frame::new(b'A', b"\0\0\0\x01settlement\0complete\0"),
                ]),
            )?;

            read_empty(&stream, b'S')?;
            let error = Frame::new(b'E', b"SERROR\0C23505\0Mlate sync\0\0").encode();
            stream.write_all(&error)?;
            read_empty(&stream, b'S')?;
            stream.write_all(
                &Frame::batch([
                    Frame::new(b'Z', b"I"),
                    Frame::new(b'C', b"SELECT 1\0"),
                    Frame::new(b'Z', b"I"),
                ]),
            )?;
            stream.write_all(&row)?;
            stream.write_all(&row)?;
            stream.write_all(&error)?;
            stream.read_closed()?;
            drop(stream);

            let next = listener.accept_in(Some(Duration::from_secs(1)))?;
            next.prepare()?;
            Database::serve(&next, [[Database::text(2, b"replacement").as_slice()]])?;
            next.read_closed()
        },
        |server| {
            let plan = try_plan::<Database>(Queries::REPLY_CAPACITY).expect("two reply values");
            topology::try_run(plan,server.addr(),(1, 1_024),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let query = runtime
                    .drive((), client.acquire())
                    .expect("frame driver")
                    .expect("request frame");
                let mut first = pin!(Task::new(MixedRow::all_rows(query)));
                let mut second = pin!(Task::new(client.command("SELECT 2")));
                let exchange = dope_fiber::fiber!('_ => async move {
                    assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());
                    let marker = client.next().await.expect("CommandComplete marker");
                    assert_eq!(marker.channel(), "settlement");
                    assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());

                    assert!(fibers::TEST.poll_once(second.as_mut()).await.is_none());
                    {
                        let error = first.as_mut().await.err().expect("failure before ReadyForQuery");
                        let fields = error.as_server().expect("server ErrorResponse").primary();
                        assert_eq!((fields.code.as_str(), fields.message), ("23505", "late sync"));
                    }

                    let (second, full) = Join::new(second.as_mut(), MixedRow::all_rows(client)).await;
                    second.expect("independent command");
                    assert!(matches!(full, Err(reply::Error::Driver(cartel_pg::Error::ReplyCapacity(Capacity::Limit {
                        resource: Resource::Values, current: 2, added: 1, limit: 2,
                    })))));
                    let row = TextQuery::run::<_, _, _, _, _, ExtractFirst<Row<'_, '_, _>>, (), _>(client, ()).await.expect("replacement query");
                    assert_eq!(row.decode().expect("replacement row").name, "replacement");
                });
                runtime.drive((), exchange).expect("late error driver");
            })?;
            server.finish()??;
            Ok(())
},
    )
    .expect("late Sync peer spawn")
}

#[test]
fn keeps_completed_rows() -> Result<(), topology::Failure> {
    use cartel_pg::api::results::Collection;
    use common::wire::checked::TextRow;

    const ORIGINAL: [(i64, &str); 2] = [(3, "retained-first"), (7, "retained-second")];
    const REPLACEMENT: [(i64, &str); 2] = [(11, "replacement-first"), (13, "replacement-second")];
    AcceptScript::with(
        |listener| {
            let wire = |(id, name): (i64, &str)| Database::text(id, name.as_bytes());
            let first = listener.accept_in(Some(Duration::from_secs(1)))?;
            first.prepare()?;
            Database::serve(&first, [ORIGINAL.into_iter().map(wire)])?;
            drop(first);

            let next = listener.accept_in(Some(Duration::from_secs(1)))?;
            next.prepare()?;
            Database::start(&next)?;
            next.write_all(&Frame::new(b'A', b"\0\0\0\x02replacement\0ready\0").encode())?;
            next.recover()?;

            read_empty(&next, b'S')?;
            read_empty(&next, b'S')?;
            next.write_all(&Frame::header(b'2', 0))?;
            for row in REPLACEMENT.into_iter().map(wire) {
                next.write_all(&Frame::new(b'D', &row).encode())?;
            }
            next.write_all(&Frame::new(b'C', b"SELECT 2\0").encode())?;
            next.write_all(startup::IDLE)?;
            next.write_all(&SELECT_ONE_IDLE)?;
            next.read_closed()
        },
        |server| {
            let mut caps = Database::CAPACITY;
            caps.inflight = 2;
            caps.requests.frames = 2;
            caps.responses.items = 2;
            caps.responses.bytes = 128;
            caps.responses.frame_bytes = 128;
            let plan = try_plan::<Database>(caps).expect("two retained values");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut original = pin!(Task::new(TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ())));
                let check = |rows: Collection<'_, '_, TextRow>, expected: [(i64, &str); 2]| {
                    assert_eq!(rows.len(), expected.len());
                    for (row, expected) in rows.iter().zip(expected) {
                        let row = row.expect("decoded batch row");
                        assert_eq!((row.lease, row.name), expected);
                    }
                };
                let exchange = dope_fiber::fiber!('_ => async move {
                    assert!(fibers::TEST.poll_once(original.as_mut()).await.is_none());
                    let notice = client.next().await.expect("replacement notification");
                    assert_eq!(
                        (notice.pid(), notice.channel(), notice.payload()),
                        (2, "replacement", "ready")
                    );
                    client.command("SELECT 1").await.expect("replacement command");
                    check(original.as_mut().await.expect("completed original batch"), ORIGINAL);
                    let (rows, command) = Join::new(TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ()), client.command("SELECT 1")).await;
                    command.expect("second entry reused");
                    check(rows.expect("reply capacity returned"), REPLACEMENT);
                });
                runtime.drive((), exchange).expect("row retention driver");
            })?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("replacement peer startup")
}

#[test]
fn response_reconnects() -> Result<(), topology::Failure> {
    for (idle, held) in [(true, false), (false, true), (false, false)] {
        AcceptScript::with(
            move |listener| listener.recovery(idle, held),
            |server| {
                let addr = server.addr();
                let config = if held {
                    <config::Config>::new(Queries::REPLY_CAPACITY)
                } else {
                    let mut capacity = Queries::ONE_INFLIGHT;
                    capacity.requests.frame_bytes = 512;
                    config::Config::with_window(capacity, Positive::from_millis::<50>())
                };
                let config = config.expect("valid pg configuration");
                {
                    let plan = port::Port::<Empty>::plan(
                        Queries::try_config().expect("database config"),
                        config,
                    );
                    topology::try_run(plan,addr,(1, 1_024),Throughput,|runtime| {
                        let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                        let mut first = pin!(held.then(|| {
                            Task::new(client.command("SELECT 1"))
                        }));
                        if let Some(first) = first.as_mut().as_pin_mut() {
                            assert!(
                                matches!(runtime.drive((), fibers::TEST.poll_once(first)), Ok(None)),
                                "first command admitted"
                            );
                        }
                        if idle || held {
                            let notice = fibers::TEST
                                .try_run(runtime, client.next())
                                .expect("replacement notification driver")
                                .expect("replacement notification");
                            assert_eq!(
                                (notice.pid(), notice.channel(), notice.payload()),
                                (2, "replacement", "ready")
                            );
                        } else {
                            let failure = runtime.drive((), client.command("SELECT 1")).expect("command driver").err();
                            assert!(matches!(failure, Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                                if timeout.phase() == cartel_pg::RequestPhase::Response));
                            assert!(
                                matches!(runtime.drive((), client.wait_ready()), Ok(Ok(()))),
                                "replacement server must reconnect"
                            );
                        }
                        assert!(
                            matches!(runtime.drive((), client.command("SELECT 1")), Ok(Ok(()))),
                            "replacement command"
                        );
                        if let Some(first) = first.as_mut().as_pin_mut() {
                            let previous = fibers::TEST.try_run(runtime, first).expect("previous request");
                            assert!(matches!(&previous, Err(error) if error.as_server().is_some_and(|server| {
                                let fields = server.primary();
                                (fields.code.as_str(), fields.message) == ("23505", "held response")
                            })), "previous generation retains its unconsumed server error: {previous:?}");
                        }
                    })?;
                }
                server.finish()?.map_err(topology::Failure::from)
},
        )
        .expect("recovery peer spawn")?;
    }
    Ok(())
}

#[test]
fn stream_reconnects() -> Result<(), topology::Failure> {
    use cartel_pg::api::traits::Stream as _;

    AcceptScript::with(
        |listener| {
            let first = listener.accept_in(Some(Duration::from_secs(1)))?;
            first.prepare()?;
            Database::begin(&first)?;
            let next = listener.accept_in(Some(Duration::from_secs(1)))?;
            next.prepare()?;
            Database::start(&next)?;
            let _ = first
                .write_all(&Frame::new(b'E', b"SERROR\0CXX000\0Mstale generation\0\0").encode());
            let _ = first.write_all(startup::IDLE);
            next.recover()
        },
        |server| {
            let config = config::Config::with_window(
                Queries::REPLY_CAPACITY,
                Positive::from_millis::<50>(),
            )
            .expect("valid pg configuration");
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("database config"),
                config,
            );
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                let failure = runtime.drive((), stream.next()).expect("stream driver").err();
                assert!(matches!(failure, Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                    if timeout.phase() == cartel_pg::RequestPhase::Response));
                assert!(
                    matches!(runtime.drive((), client.wait_ready()), Ok(Ok(()))),
                    "replacement server must reconnect"
                );
                assert!(
                    matches!(runtime.drive((), client.command("SELECT 1")), Ok(Ok(()))),
                    "replacement command"
                );
            })?;
            server.finish()?.map_err(topology::Failure::from)
        },
    )
    .expect("stream recovery peer spawn")
}
