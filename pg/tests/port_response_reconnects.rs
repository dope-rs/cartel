use crate::common::postgres::accept;
use crate::common::postgres::retire;
use cartel_pg::api::results::Row;
use cartel_pg::api::tx::Builder;
use cartel_pg::port::ready::RoundRobin;
use dope::core::executor::{Build as _, session::Session};
use dope::core::platform::thread;
use dope::manifold::network::listener::topology::Layout;
use dope::runtime::process;
use dope::runtime::random::HashState;
use std::mem::MaybeUninit;
use std::{
    net::{SocketAddr, TcpListener},
    num::NonZero,
    pin::pin,
    task::Poll,
    time::Duration,
};

use cartel_pg::{api, port, port::config, reply};
use common::wire::checked::{Database, TextQuery};
use common::{port::*, topology};
use dope::core::executor::task::{Join, PollFn, Task};
use dope::{
    core::driver::{route::Id, schedule::LIMIT},
    manifold::network::{conn::event::ConnectError, wire::Identity},
    manifold::{app::env::Bundle, client::attempt::ConnectFault, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{
    fibers,
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;

use crate::common::postgres::{self, accept::Listener as _};

type Env = Bundle<Tcp, Identity, Throughput>;

pub mod common;

#[test]
fn keeps_healthy_connection() {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let ((), peer) = thread::Join::scope(
        move || retire::partial_pool(listener),
        process::STACK,
        |join| {
            let result = (|| {
                let mut capacity = Queries::try_reply()
                    .expect("PostgreSQL capacity")
                    .capacities();
                capacity.connections = 2;
                let config: config::Config =
                    config::Config::new(capacity).expect("two connection capacity");
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    config,
                );
                topology::try_run(
                    plan,
                    addr,
                    (1, 1_000),
                    Throughput,
                    |runtime| {
                        let client = runtime.root_client();
                        fibers::TEST
                            .try_run(
                                runtime,
                                PollFn::new(|context| {
                                    if client.live_count() == 1 && client.is_failed() {
                                        Poll::Ready(())
                                    } else {
                                        context.wake();
                                        Poll::Pending
                                    }
                                }),
                            )
                            .expect("one healthy connection and one refused reconnect");
                        assert!(matches!(
                            runtime.drive(client.wait_ready()),
                            Ok(Err(reply::Error::Open(reply::Open::Transport {
                                cause: ConnectFault::Transport(ConnectError::Connect(errno)),
                                ..
                            }))) if errno.is_refused()
                        ));
                        assert!(matches!(
                            runtime.drive(client.command("SELECT 1")),
                            Ok(Ok(()))
                        ));
                        fibers::TEST
                            .try_run(
                                runtime,
                                PollFn::new(|context| {
                                    if client.live_count() == 0 {
                                        Poll::Ready(())
                                    } else {
                                        context.wake();
                                        Poll::Pending
                                    }
                                }),
                            )
                            .expect("all connections closed");
                        assert!(matches!(
                            runtime.drive(client.command("SELECT 1")),
                            Ok(Err(reply::Error::Open(reply::Open::Transport {
                                cause: ConnectFault::Transport(ConnectError::Connect(errno)),
                                ..
                            }))) if errno.is_refused()
                        ));
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("PostgreSQL installation")
                            .expect("PostgreSQL session")
                    },
                )
                .expect("PostgreSQL topology");
            })();
            (result, join.finish())
        },
    )
    .expect("PostgreSQL peer start and join");
    peer.expect("partial pool");
}

#[test]
fn reconnects_stalled_input() {
    AcceptScript::with(retire::stalled_partial, |server| {
        let config: config::Config = config::Config::with_window(
            Queries::try_reply()
                .expect("PostgreSQL capacity")
                .capacities(),
            Positive::from_secs::<2>(),
        )
        .expect("PostgreSQL admission deadline");
        let plan =
            port::Port::<Queries>::plan(Queries::try_config().expect("database config"), config);
        topology::try_run(
            plan,
            server.addr(),
            (1, 1_000),
            retire::ShortIdle,
            |runtime| {
                let client = runtime.root_client();
                for _ in 0..2 {
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 1")),
                        Ok(Ok(()))
                    ));
                }
            },
            |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
            },
        )
        .expect("PostgreSQL topology");
        assert!(
            matches!(server.finish(), Ok(Ok(()))),
            "PostgreSQL peer completion"
        );
    })
    .expect("spawn PostgreSQL peer");
}

#[test]
fn rejects_unsolicited_tail() {
    for limited in [false, true] {
        let mut capacity = Queries::try_reply()
            .expect("PostgreSQL capacity")
            .capacities();
        capacity.inflight = 1;
        let config: config::Config =
            config::Config::with_window(capacity, Positive::from_millis::<100>())
                .expect("PostgreSQL admission deadline");
        AcceptScript::with(
            |peer| retire::unsolicited_partial(peer.accept()?),
            |server| {
                let plan = port::Port::<Queries>::plan(Queries::try_config().expect("database config"), config);
                topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                    let client = runtime.root_client();
                    assert!(matches!(
                        runtime.drive(client.wait_ready()),
                        Ok(Ok(()))
                    ));
                    let mut first = pin!(Task::new(client.command("SELECT 1")));
                    let mut second = pin!(Task::new(client.command("SELECT 1")));
                    runtime.drive(PollFn::admitted(|admit| {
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
                    assert!(matches!(runtime.drive(first.as_mut()), Ok(Ok(()))));
                    fibers::TEST
                        .try_pause(runtime, Duration::from_millis(20))
                        .expect("process unsolicited partial response");
                    assert!(
                        matches!(
                            runtime.drive(second.as_mut()),
                            Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                                if timeout.phase() == cartel_pg::RequestPhase::Admission
                        ),
                        "an unsolicited partial response must not admit the next request; limited={limited}"
                    );
                },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
                assert!(
                    matches!(server.finish(), Ok(Ok(()))),
                    "PostgreSQL peer completion"
                );
            },
        )
        .expect("spawn PostgreSQL peer");
    }
}

#[test]
fn resumes_pinned_request() {
    use dope::core::driver::settings::claim;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener, service},
    };
    use dope_fiber::net::server;
    use postgres::{retire, startup};

    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
    let addr = bound.local_addr();
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let node = port::Port::<Queries>::plan(
        Queries::try_config().expect("database config"),
        Queries::try_reply().expect("PostgreSQL capacity"),
    )
    .assemble::<Env>(snapshot, Duration::from_millis(1), Duration::from_secs(1))
    .expect("PostgreSQL plan");
    let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<1>(), Identity);
    let layout = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<1>());
    let layout = claim::Needs::from_tree(&(&node, &layout))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    ().run(
        layout,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let port::Node {
                settings,
                set,
                plan,
            } = node;
            let (root, protocol, ingress) =
                settings.prepare(session.driver()).expect("PostgreSQL port");
            let root = pin!(root);
            let root = root.as_ref().get_ref();
            let host = root
                .try_bind::<Env>(protocol, ingress, plan, set, session.driver())
                .expect("PostgreSQL connector");
            let hash = HashState::new(session.driver(), listener::Domain::DEFAULT);
            let port = peer
                .try_build(session.driver().storage())
                .expect("peer storage");
            let watch = listener::Watch::new();
            let listener = server::Listener::<KeyTag<1>, Tcp, Identity, _>::adopt(
                &port,
                server::Config {
                    direct_flights: 0.into(),
                    bind: addr,
                    backlog: socket::Backlog::fixed::<1>(),
                    stream: Default::default(),
                    transport: Default::default(),
                    egress: Default::default(),
                    bound,
                    wire: Identity,
                },
                |cause| cause.eliminate(),
                hash,
                &watch,
                session.driver(),
            )
            .expect("install peer");
            let peer = listener.handle();
            Session::run_for(
                session,
                topology::App::new(host, listener),
                GUARD,
                |runtime| {
                    let client = runtime.client(topology::App::connector);
                    let mut io = fibers::TEST
                        .try_run(
                            runtime,
                            dope_fiber::fiber!('_ => async move {
                                let mut io = peer.accept().await.ok().expect("peer connection");
                                startup::request(&mut io, true).await;
                                assert!(io.write_all(startup::AUTHENTICATED).await.is_ok());
                                startup::request(&mut io, false).await;
                                assert!(io.write_all(startup::IDLE).await.is_ok());
                                io
                            }),
                        )
                        .expect("startup driver");
                    let peer = &mut io;
                    let exchange = dope_fiber::fiber!('_ => async move {
                        startup::request(peer, false).await;
                        assert!(peer.write_all(retire::ASYNCHRONOUS_PARTIAL[0].0).await.is_ok());
                    });
                    let (tx, ()) = fibers::TEST
                        .try_run(runtime, Join::new(Builder::new(client).begin(), exchange))
                        .expect("begin driver");
                    let tx = tx.ok().expect("transaction");
                    for (index, (_, tail)) in retire::ASYNCHRONOUS_PARTIAL.into_iter().enumerate() {
                        fibers::TEST
                            .try_pause(runtime, Duration::from_millis(20))
                            .expect("process asynchronous prefix");
                        let mut command = pin!(Task::new(tx.query().command("SELECT 1")));
                        assert!(matches!(
                            runtime.drive(fibers::TEST.poll_once(command.as_mut())),
                            Ok(None)
                        ));
                        assert!(matches!(
                            fibers::TEST.try_run(runtime, io.write_all(tail)),
                            Ok(Ok(()))
                        ));
                        let response = retire::ASYNCHRONOUS_PARTIAL
                            .get(index + 1)
                            .map_or(retire::TRANSACTION_SELECT, |(prefix, _)| *prefix);
                        let peer = &mut io;
                        let exchange = dope_fiber::fiber!('_ => async move {
                            startup::request(peer, false).await;
                            assert!(peer.write_all(response).await.is_ok());
                        });
                        let (result, ()) = fibers::TEST
                            .try_run(runtime, Join::new(command.as_mut(), exchange))
                            .expect("pinned SELECT driver");
                        assert!(matches!(result, Ok(())));
                    }
                    let notice = runtime
                        .drive(client.next())
                        .expect("notification driver")
                        .ok()
                        .expect("asynchronous notification");
                    assert_eq!(
                        (notice.pid(), notice.channel(), notice.payload()),
                        (7, "partial", "ready")
                    );
                    let peer = &mut io;
                    let exchange = dope_fiber::fiber!('_ => async move {
                        startup::request(peer, false).await;
                        assert!(peer.write_all(retire::COMMITTED).await.is_ok());
                    });
                    let (result, ()) = fibers::TEST
                        .try_run(runtime, Join::new(tx.commit(), exchange))
                        .expect("commit driver");
                    assert!(matches!(result, Ok(())));
                },
            )
            .expect("application session");
        },
        |native| native.expect("native runtime"),
    );
    assert!(
        matches!(reports.events(), Ok(events) if events.is_empty()),
        "unexpected reclamation"
    );
}

#[test]
fn keeps_pipelined_request() {
    AcceptScript::with(
        |peer| retire::detached_partial(peer.accept()?),
        |server| {
            let plan = port::Port::<Queries>::plan(
                Queries::try_config().expect("database config"),
                Queries::try_reply().expect("PostgreSQL capacity"),
            );
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |runtime| {
                    let client = runtime.root_client();
                    assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(fibers::TEST.poll_once(client.command("SELECT 1"))),
                        Ok(None)
                    ));
                    fibers::TEST
                        .try_pause(runtime, Duration::from_millis(20))
                        .expect("process detached partial response");
                    assert!(matches!(
                        runtime.drive(client.command("SELECT 2")),
                        Ok(Ok(()))
                    ));
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL topology");
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "PostgreSQL peer completion"
            );
        },
    )
    .expect("spawn PostgreSQL peer");
}

#[test]
fn pending_ready_settles() {
    const COMMANDS: usize = LIMIT + 1;
    const CAPACITY: usize = COMMANDS + 4;
    AcceptScript::with(
        |listener| listener.group_settle(),
        |server| {
            let address = server.addr();
            let mut server = Some(server);
            let config: config::Config = config::Config::new(config::Capacities {
                connections: 1,
                inflight: CAPACITY,
                admission_waiters: 2,
                requests: config::Request {
                    frames: CAPACITY,
                    frame_bytes: 16_384,
                },
                responses: config::Response {
                    items: CAPACITY,
                    bytes: 4096,
                    frame_bytes: 128,
                },
                notifications: config::Notification {
                    items: 1,
                    bytes: 64,
                },
            })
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
            topology::try_run(
                plan,
                address,
                (1, 1_000),
                Throughput,
                |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive(client.wait_ready())
                        .expect("ready driver")
                        .ok()
                        .expect("ready PostgreSQL");
                    let mut tx = Some(
                        runtime
                            .drive(Builder::new(client).begin())
                            .expect("begin driver")
                            .ok()
                            .expect("transaction"),
                    );
                    let tx_ptr: *mut Option<_> = &mut tx;
                    let mut out = MaybeUninit::uninit();
                    let query = Box::pin(Task::new(
                        tx.as_ref()
                            .expect("transaction")
                            .query()
                            .run_group::<TextQuery, _, _, COMMANDS>([(); COMMANDS], &mut out),
                    ));
                    runtime
                        .drive_on(
                            Duration::from_secs(1),
                            postgres::Quarantine::new(query, move || {
                                // SAFETY: the root destroys the only future borrowing this
                                // guard before this callback. The outer Option stays live
                                // and is not accessed while the root owns that future.
                                drop(unsafe { (*tx_ptr).take() });
                            }),
                        )
                        .expect("quarantine after yielded ReadyForQuery drain")
                        .expect("one quarantine continuation");
                    assert!(tx.is_none());
                    let next = runtime.drive_on(Duration::from_secs(1), client.wait_ready());
                    if !matches!(&next, Ok(Ok(()))) {
                        let peer = server
                            .take()
                            .expect("settlement peer")
                            .finish()
                            .expect("settlement peer lifecycle");
                        let cause = next
                            .as_ref()
                            .map(|ready| ready.as_ref().err().map(reply::Error::kind));
                        assert!(
                            matches!(&next, Ok(Ok(()))),
                            "replacement: {cause:?}; settlement peer: {peer:?}"
                        );
                    }
                    next.expect("replacement driver")
                        .ok()
                        .expect("replacement connection");
                    runtime
                        .drive(client.command("SELECT 1"))
                        .expect("replacement command driver")
                        .ok()
                        .expect("replacement command");
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL topology");
            server
                .take()
                .expect("settlement peer")
                .finish()
                .expect("settlement peer lifecycle")
                .expect("settlement peer");
        },
    )
    .expect("settlement peer spawn");
}

#[test]
fn late_error_keeps_batch() {
    use cartel_core::reply::usage::{Capacity, Resource};
    use common::wire::checked::MixedRow;

    AcceptScript::with(accept::late_collect, |server| {
        let plan = port::Port::<Database>::plan(
            Queries::try_config().expect("database config"),
            Queries::try_reply().expect("two reply values"),
        );
        topology::try_run(plan,server.addr(),(1, 1_024),Throughput,|runtime| {
            let client = runtime.root_client();
            assert!(matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))));
            let query = runtime
                .drive(client.acquire())
                .expect("frame driver")
                .ok()
                .expect("request frame");
            let mut first = pin!(Task::new(MixedRow::all_rows(query)));
            let mut second = pin!(Task::new(client.command("SELECT 2")));
            let exchange = dope_fiber::fiber!('_ => async move {
                assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());
                let marker = client.next().await.ok().expect("CommandComplete marker");
                assert_eq!(marker.channel(), "settlement");
                assert!(fibers::TEST.poll_once(first.as_mut()).await.is_none());

                assert!(fibers::TEST.poll_once(second.as_mut()).await.is_none());
                let Err(reply::Error::Server(error)) = first.as_mut().await else {
                    panic!("expected a server error before ReadyForQuery");
                };
                let fields = error.fields();
                assert_eq!((fields.code().as_str(), fields.message()), ("23505", "late sync"));
                drop(error);

                let (second, full) = Join::new(second.as_mut(), MixedRow::all_rows(client)).await;
                second.ok().expect("independent command");
                let Err(reply::Error::Driver(cartel_pg::Error::ReplyCapacity(Capacity::Limit {
                    resource: Resource::Values, current, added, limit,
                }))) = full else {
                    panic!("expected a full collected reply");
                };
                assert_eq!((current, added, limit), (2, 1, 2));
                let row = client.run_first::<TextQuery, _, _, Row<'_, '_, _>>(()).await.ok().expect("replacement query");
                assert_eq!(row.decode().expect("replacement row").name, "replacement");
            });
            runtime.drive(exchange).expect("late error driver");
        },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
        server
            .finish()
            .expect("server")
            .expect("late Sync error peer");
    })
    .expect("late Sync peer spawn");
}

#[test]
fn keeps_completed_rows() {
    AcceptScript::with(accept::completed_all_reconnect, |server| {
        let mut caps = Database::config()
            .expect("PostgreSQL capacity")
            .capacities();
        caps.inflight = 2;
        caps.requests.frames = 2;
        caps.responses.items = 2;
        caps.responses.bytes = 128;
        caps.responses.frame_bytes = 128;
        let plan = port::Port::<Database>::plan(
            Queries::try_config().expect("database config"),
            config::Config::<RoundRobin>::new(caps).expect("two retained values"),
        );
        topology::try_run(
            plan,
            server.addr(),
            (1, 1_000),
            Throughput,
            |runtime| {
                let client = runtime.root_client();
                runtime
                    .drive(client.wait_ready())
                    .expect("ready driver")
                    .ok()
                    .expect("ready PostgreSQL");
                let mut original = pin!(Task::new(client.run_all::<TextQuery, _, _>(())));
                assert!(
                    runtime
                        .drive(fibers::TEST.poll_once(original.as_mut()))
                        .expect("original admission")
                        .is_none()
                );
                let notice = runtime
                    .drive(client.next())
                    .expect("notification driver")
                    .ok()
                    .expect("replacement notification");
                assert_eq!(
                    (notice.pid(), notice.channel(), notice.payload()),
                    (2, "replacement", "ready")
                );
                runtime
                    .drive(client.command("SELECT 1"))
                    .expect("replacement driver")
                    .ok()
                    .expect("replacement command");

                let rows = runtime
                    .drive(original.as_mut())
                    .expect("original driver")
                    .ok()
                    .expect("completed original batch");
                assert_eq!(rows.len(), 2);
                for (row, expected) in rows
                    .iter()
                    .zip([(3, "retained-first"), (7, "retained-second")])
                {
                    let row = row.expect("retained row");
                    assert_eq!((row.lease, row.name), expected);
                }
                drop(rows);

                let (rows, command) = runtime
                    .drive(Join::new(
                        client.run_all::<TextQuery, _, _>(()),
                        client.command("SELECT 1"),
                    ))
                    .expect("reused capacity driver");
                command.ok().expect("second entry reused");
                let rows = rows.ok().expect("reply capacity returned");
                assert_eq!(rows.len(), 2);
                for (row, expected) in rows
                    .iter()
                    .zip([(11, "replacement-first"), (13, "replacement-second")])
                {
                    let row = row.expect("replacement row");
                    assert_eq!((row.lease, row.name), expected);
                }
            },
            |native| {
                native
                    .expect("native runtime")
                    .expect("PostgreSQL installation")
                    .expect("PostgreSQL session")
            },
        )
        .expect("PostgreSQL topology");
        server
            .finish()
            .expect("peer lifecycle")
            .expect("replacement peer");
    })
    .expect("replacement peer startup");
}

#[test]
fn response_reconnects() {
    for (idle, held) in [(true, false), (false, false), (false, true)] {
        AcceptScript::with(
            move |listener| listener.recovery(idle, held),
            |server| {
                let addr = server.addr();
                let capacity = config::Capacities {
                    connections: 1,
                    inflight: 1,
                    admission_waiters: 2,
                    requests: config::Request {
                        frames: 1,
                        frame_bytes: 512,
                    },
                    responses: config::Response {
                        items: 1,
                        bytes: 128,
                        frame_bytes: 128,
                    },
                    notifications: config::Notification {
                        items: 1,
                        bytes: 128,
                    },
                };
                let config = if held {
                    Queries::try_reply()
                } else {
                    config::Config::with_window(capacity, Positive::from_millis::<50>())
                };
                let config = config.expect("valid pg configuration");
                {
                    let plan = port::Port::<Queries>::plan(
                        Queries::try_config().expect("database config"),
                        config,
                    );
                    topology::try_run(plan,addr,(1, 1_024),Throughput,|runtime| {
                        let client: api::Client<'_, '_, '_, _> =
                            runtime.root_client();
                        assert!(
                            matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))),
                            "PostgreSQL connection ready"
                        );
                        let mut first = pin!(held.then(|| {
                            Task::new(client.command("SELECT 1"))
                        }));
                        if let Some(first) = first.as_mut().as_pin_mut() {
                            assert!(
                                matches!(runtime.drive(fibers::TEST.poll_once(first)), Ok(None)),
                                "first command admitted"
                            );
                        }
                        if idle || held {
                            let notice = fibers::TEST
                                .try_run(runtime, client.next())
                                .expect("replacement notification driver")
                                .ok()
                                .expect("replacement notification");
                            assert_eq!(
                                (notice.pid(), notice.channel(), notice.payload()),
                                (2, "replacement", "ready")
                            );
                        } else {
                            assert!(
                                matches!(
                                    runtime.drive(client.command("SELECT 1")),
                                    Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))))
                                        if timeout.phase() == cartel_pg::RequestPhase::Response
                                ),
                                "response must time out"
                            );
                            assert!(
                                matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))),
                                "replacement server must reconnect"
                            );
                        }
                        assert!(
                            matches!(runtime.drive(client.command("SELECT 1")), Ok(Ok(()))),
                            "replacement command"
                        );
                        if let Some(first) = first.as_mut().as_pin_mut() {
                            assert!(
                                matches!(
                                    fibers::TEST.try_run(runtime, first),
                                    Ok(Err(reply::Error::Server(error)))
                                        if error.fields().code().as_str() == "23505"
                                            && error.fields().message() == "held response"
                                ),
                                "previous generation retains its unconsumed server error"
                            );
                        }
                    },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
                }
                server.finish().expect("server").expect("recovery peer");
            },
        )
        .expect("recovery peer spawn");
    }
}
