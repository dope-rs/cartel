use crate::common::{Probe as _, external::runtime::Operation, postgres::retire};
use cartel_pg::api::{Client, ExtractAll, ExtractFirst, results::Row, traits::Stream as _};
use dope::core::dope_sys::thread;
use dope::core::driver::schedule::app::PollResult;
use dope::runtime::process;
use dope_fiber::{
    session::Drive as _,
    task::{Join, PollFn, Task},
};
use std::mem::MaybeUninit;
use std::{
    net::{SocketAddr, TcpListener},
    num::NonZero,
    pin::pin,
    task::Poll,
    time::Duration,
};

use crate::common::wire::checked::{Database, TextQuery};
use crate::common::{port::*, topology};
use cartel_pg::{port, port::config, reply, schema::TypedQuery as _};
use dope::{
    core::driver::schedule::LIMIT,
    manifold::network::conn::event::ConnectError,
    manifold::{client::attempt::ConnectFault, timing::Throughput},
};
use dope_test::{
    harness::{GUARD, peer::AcceptScript},
    turn,
};
use o3::base::time::Positive;

use crate::common::postgres::{
    self, Error, Frame, PendingGroup, SELECT_ONE_IDLE,
    accept::{Listener as _, Recovery},
    group::COMMAND_ERROR,
    read_empty,
    startup::{self, Stream as _},
};
use dope_test::harness::peer;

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
                        turn::TEST.within(PollFn::new(move |context| {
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
                    client.command("SELECT 1").await.map_err(Operation::from).expect("healthy connection");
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
            let plan = try_window::<Empty>(Queries::REPLY_CAPACITY, Positive::from_secs::<2>())
                .expect("PostgreSQL admission deadline");
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                retire::ShortIdle,
                |runtime| {
                    let client = runtime.root_client();
                    try_drive(runtime, client.migrate(["SELECT 1"; 2]))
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
                let plan = try_window::<Empty>(capacity, Positive::from_millis::<100>())
                    .expect("PostgreSQL admission deadline");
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
                                PollResult::Polled(Poll::Pending)
                            ));
                        }
                        Poll::Ready(())
                    })).expect("both commands polled before responses");
                    assert!(matches!(runtime.drive((), first.as_mut()), Ok(Ok(()))));
                    turn::TEST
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
        let mut io = turn::TEST
            .try_run(runtime, Request::try_accept(peer, startup::IDLE))
            .expect("startup driver")
            .ok()
            .expect("peer handshake");
        let begin = retire::ASYNCHRONOUS_PARTIAL[0].0;
        let tx =
            Request::try_exchange(runtime, &mut io, client.begin(), begin).expect("transaction");
        for (index, (_, tail)) in retire::ASYNCHRONOUS_PARTIAL.into_iter().enumerate() {
            turn::TEST
                .try_pause(runtime, Duration::from_millis(20))
                .expect("process asynchronous prefix");
            let mut command = pin!(Task::new(Client::from(&tx).command("SELECT 1")));
            assert_pending(runtime, command.as_mut());
            assert!(matches!(
                turn::TEST.try_run(runtime, io.write_all(tail)),
                Ok(Ok(()))
            ));
            let response = retire::ASYNCHRONOUS_PARTIAL
                .get(index + 1)
                .map_or(retire::TRANSACTION_SELECT, |(prefix, _)| *prefix);
            Request::try_exchange(runtime, &mut io, command.as_mut(), response)
                .expect("pinned SELECT");
        }
        let notice = try_drive(runtime, client.next()).expect("asynchronous notification");
        assert_eq!(
            (notice.pid(), notice.channel(), notice.payload()),
            (7, "partial", "ready")
        );
        Request::try_exchange(runtime, &mut io, tx.commit(), retire::COMMITTED).expect("commit");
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
                assert_pending(runtime, client.command("SELECT 1"));
                turn::TEST
                    .try_pause(runtime, Duration::from_millis(20))
                    .expect("process detached partial response");
                try_drive(runtime, client.command("SELECT 2")).expect("pipelined command");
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
    use crate::common::wire::checked::MixedRow;
    use cartel_core::reply::usage::{Capacity, Resource};

    AcceptScript::with(
        |listener| {
            let stream = listener.prepared(Some(Duration::from_secs(1)))?;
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

            let next = listener.prepared(Some(Duration::from_secs(1)))?;
            Database::serve(&next, [[Database::text(2, b"replacement").as_slice()]])?;
            next.read_closed()
        },
        |server| {
            let plan = try_plan::<Database>(Queries::REPLY_CAPACITY).expect("two reply values");
            topology::try_run(plan,server.addr(),(1, 1_024),Throughput,|runtime| {
                let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                let query = try_drive(runtime, client.acquire()).expect("request frame");
                let mut first = pin!(Task::new(MixedRow::all_rows(query)));
                let mut second = pin!(Task::new(client.command("SELECT 2")));
                let exchange = dope_fiber::fiber!('_ => async move {
                    assert!(turn::TEST.poll_once(first.as_mut()).await.is_none());
                    let marker = client.next().await.map_err(Operation::from).expect("CommandComplete marker");
                    assert_eq!(marker.channel(), "settlement");
                    assert!(turn::TEST.poll_once(first.as_mut()).await.is_none());

                    assert!(turn::TEST.poll_once(second.as_mut()).await.is_none());
                    {
                        let Err(reply::Error::Server(server)) = first.as_mut().await else {
                            panic!("server ErrorResponse before ReadyForQuery")
                        };
                        let fields = server.primary();
                        assert_eq!((fields.code.as_str(), fields.message), ("23505", "late sync"));
                    }

                    let (second, full) = Join::new(second.as_mut(), MixedRow::all_rows(client)).await;
                    second.map_err(Operation::from).expect("independent command");
                    assert!(matches!(full, Err(reply::Error::Driver(cartel_pg::Error::ReplyCapacity(Capacity::Limit {
                        resource: Resource::Values, current: 2, added: 1, limit: 2,
                    })))));
                    let row = TextQuery::run::<_, _, _, _, _, ExtractFirst<Row<'_, '_, _>>, (), _>(client, ()).await.map_err(Operation::from).expect("replacement query");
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
    use crate::common::wire::checked::TextRow;
    use cartel_pg::api::results::Collection;

    const ORIGINAL: [(i64, &str); 2] = [(3, "retained-first"), (7, "retained-second")];
    const REPLACEMENT: [(i64, &str); 2] = [(11, "replacement-first"), (13, "replacement-second")];
    AcceptScript::with(
        |listener| {
            let wire = |(id, name): (i64, &str)| Database::text(id, name.as_bytes());
            let first = listener.prepared(Some(Duration::from_secs(1)))?;
            Database::serve(&first, [ORIGINAL.into_iter().map(wire)])?;
            drop(first);

            let next = listener.prepared(Some(Duration::from_secs(1)))?;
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
                    assert!(turn::TEST.poll_once(original.as_mut()).await.is_none());
                    let notice = client.next().await.map_err(Operation::from).expect("replacement notification");
                    assert_eq!(
                        (notice.pid(), notice.channel(), notice.payload()),
                        (2, "replacement", "ready")
                    );
                    client.command("SELECT 1").await.map_err(Operation::from).expect("replacement command");
                    check(original.as_mut().await.map_err(Operation::from).expect("completed original batch"), ORIGINAL);
                    let (rows, command) = Join::new(TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ()), client.command("SELECT 1")).await;
                    command.map_err(Operation::from).expect("second entry reused");
                    check(rows.map_err(Operation::from).expect("reply capacity returned"), REPLACEMENT);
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
    for case in [
        Recovery::Idle,
        Recovery::Held,
        Recovery::Command,
        Recovery::Stream,
    ] {
        AcceptScript::with(
            move |listener| listener.recovery(case),
            |server| {
                let window = Positive::from_millis::<50>();
                if case == Recovery::Stream {
                    let plan = try_window::<Database>(Queries::REPLY_CAPACITY, window)
                        .expect("valid pg configuration");
                    topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                        let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                        let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(client, ());
                        let failure = runtime.drive((), stream.next()).expect("stream driver");
                        assert!(matches!(failure, Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                            if timeout.phase() == cartel_pg::RequestPhase::Response));
                        try_drive(runtime, client.wait_ready()).expect("replacement server must reconnect");
                        try_drive(runtime, client.command("SELECT 1")).expect("replacement command");
                    })?;
                    return server.finish()?.map_err(topology::Failure::from);
                }
                let plan = if case == Recovery::Held {
                    try_plan::<Empty>(Queries::REPLY_CAPACITY)
                } else {
                    let mut capacity = Queries::ONE_INFLIGHT;
                    capacity.requests.frame_bytes = 512;
                    try_window::<Empty>(capacity, window)
                }
                .expect("valid pg configuration");
                topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let mut first = pin!((case == Recovery::Held).then(|| Task::new(client.command("SELECT 1"))));
                    if let Some(first) = first.as_mut().as_pin_mut() {
                        assert_pending(runtime, first);
                    }
                    if case != Recovery::Command {
                        let notice = turn::TEST
                            .try_run(runtime, client.next())
                            .expect("replacement notification driver")
                            .map_err(Operation::from).expect("replacement notification");
                        assert_eq!(
                            (notice.pid(), notice.channel(), notice.payload()),
                            (2, "replacement", "ready")
                        );
                    } else {
                        let failure = runtime.drive((), client.command("SELECT 1")).expect("command driver");
                        assert!(matches!(failure, Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout)))
                            if timeout.phase() == cartel_pg::RequestPhase::Response));
                        try_drive(runtime, client.wait_ready()).expect("replacement server must reconnect");
                    }
                    try_drive(runtime, client.command("SELECT 1")).expect("replacement command");
                    if let Some(first) = first.as_mut().as_pin_mut() {
                        let previous = turn::TEST.try_run(runtime, first).expect("previous request");
                        assert!(matches!(&previous, Err(reply::Error::Server(server)) if {
                            let fields = server.primary();
                            (fields.code.as_str(), fields.message) == ("23505", "held response")
                        }), "previous generation retains its unconsumed server error: {:?}", previous.as_ref().map_err(reply::Error::kind));
                    }
                })?;
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("recovery peer spawn")?;
    }
    Ok(())
}
