use crate::common::connect;
use cartel_redis::client;
use cartel_redis::client::plan;
use cartel_redis::protocol::parser::frame::Groups;
use cartel_redis::protocol::parser::storage;
use dope::core::executor::{Build as _, session::Session};
use dope::manifold::network::listener::topology::Layout;
use dope::runtime::random::HashState;
use dope_test::harness::peer;
use std::pin::pin;
use std::{net::Shutdown, time::Duration};

use cartel_redis::protocol::parser::frame::Plan;
use cartel_redis::{
    client::{
        settings,
        settings::{Builder, Bulk},
    },
    value::{self, reply},
};
use common::{
    session::{config, held::*},
    topology,
};
use dope::core::executor::task::{Join, Task};
use dope::{
    core::driver::route::Id,
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{
    fibers,
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;

type Env = Bundle<Tcp, Identity, Throughput>;

pub mod common;

fn assert_committed_close<T, B>(result: Result<T, reply::Failure<cartel_redis::Error<'_>, B>>) {
    let error = result
        .err()
        .expect("a saved request must fail when its peer closes");
    assert!(
        matches!(
            error,
            reply::Failure::Control(cartel_redis::Error::Closed(
                dope::manifold::client::close::Reason::Remote
                    | dope::manifold::client::close::Reason::Transport
            ))
        ),
        "unexpected close failure"
    );
}

#[test]
fn rejects_unsolicited_tail() {
    let config = config(Positive::from_secs::<1>()).expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(GUARD))?;
            let mut request = [0; PING.len()];
            socket.read_exact(&mut request)?;
            assert_eq!(request, PING);
            socket.write_all(b"+PONG\r\n+PO")?;
            match socket.read(&mut request[..1])? {
                0 => Ok::<_, peer::Error>(()),
                _ => {
                    socket.read_exact(&mut request[1..])?;
                    assert_eq!(request, PING);
                    socket.write_all(b"NG\r\n")
                }
            }
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |rt| {
                        let redis = rt.root_client();
                        let mut conn = fibers::TEST
                            .try_run(rt, redis.connection())
                            .expect("acquire connection")
                            .ok()
                            .expect("lease connection");
                        assert!(matches!(
                            fibers::TEST.try_run(rt, conn.command::<(), _>(&[b"PING"])),
                            Ok(Ok(()))
                        ));
                        fibers::TEST
                            .try_pause(rt, Duration::from_millis(20))
                            .expect("process unsolicited partial response");
                        assert!(
                            matches!(
                                fibers::TEST.try_run(rt, conn.command::<(), _>(&[b"PING"])),
                                Ok(Err(reply::Failure::Control(
                                    cartel_redis::Error::Unavailable
                                )))
                            ),
                            "an unsolicited partial response must not belong to the next request"
                        );
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
                    },
                );
            assert!(
                matches!(reports.events(), Ok(events) if events.is_empty()),
                "unexpected reclamation"
            );
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "Redis peer completion"
            );
        },
    )
    .expect("spawn Redis peer");
}

#[test]
fn keeps_next_request() {
    const CLIENT_ID: &[u8] = b"*2\r\n$6\r\nCLIENT\r\n$2\r\nID\r\n";
    let config = config(Positive::from_secs::<1>()).expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(GUARD))?;
            let mut ping = [0; PING.len()];
            socket.read_exact(&mut ping)?;
            assert_eq!(ping, PING);
            socket.write_all(b"+PO")?;
            let mut request = [0; CLIENT_ID.len()];
            socket.read_exact(&mut request)?;
            assert_eq!(request, CLIENT_ID);
            socket.write_all(b"NG\r\n:7\r\n")
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |rt| {
                        let redis = rt.root_client();
                        let mut conn = fibers::TEST
                            .try_run(rt, redis.connection())
                            .expect("acquire connection")
                            .ok()
                            .expect("lease connection");
                        assert!(matches!(
                            rt.drive(fibers::TEST.poll_once(conn.command::<(), _>(&[b"PING"]))),
                            Ok(None)
                        ));
                        fibers::TEST
                            .try_pause(rt, Duration::from_millis(20))
                            .expect("process detached partial response");
                        assert!(matches!(
                            fibers::TEST.try_run(rt, conn.command::<i64, _>(&[b"CLIENT", b"ID"])),
                            Ok(Ok(7))
                        ));
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
                    },
                );
            assert!(
                matches!(reports.events(), Ok(events) if events.is_empty()),
                "unexpected reclamation"
            );
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "Redis peer completion"
            );
        },
    )
    .expect("spawn Redis peer");
}

#[test]
fn keeps_truncated_reply() {
    use cartel_redis::protocol::{Error, Line, Truncated};

    for partial in [b"+PO".as_slice(), b"$3\r\nx".as_slice()] {
        let config = config(Positive::from_secs::<1>()).expect("valid redis configuration");
        AcceptScript::with(
            move |peer| {
                let socket = peer.accept()?;
                socket.read_wait(Some(GUARD))?;
                let mut request = [0; PING.len()];
                socket.read_exact(&mut request)?;
                assert_eq!(request, PING);
                socket.write_all(partial)?;
                socket.shutdown(Shutdown::Write)?;
                assert_eq!(socket.read(&mut request[..1])?, 0);
                Ok::<_, peer::Error>(())
            },
            |server| {
                let reports = topology::Prepared::try_from((config, server.addr()))
                    .expect("Redis topology")
                    .run(
                        |rt| {
                            let redis = rt.root_client();
                            let result = fibers::TEST
                                .try_run(rt, redis.command::<(), _>(&[b"PING"]))
                                .expect("drive truncated response");
                            assert!(match (partial[0], result) {
                                (
                                    b'+',
                                    Err(reply::Failure::Control(cartel_redis::Error::Protocol(
                                        Error::Truncated(Truncated::Line {
                                            kind: Line::Status,
                                            start,
                                            actual,
                                        }),
                                    ))),
                                ) => start.get() == 1 && actual.get() == 3,
                                (
                                    b'$',
                                    Err(reply::Failure::Control(cartel_redis::Error::Protocol(
                                        Error::Truncated(Truncated::Bulk { actual, required }),
                                    ))),
                                ) => actual.get() == 5 && required.get() == 9,
                                _ => false,
                            });
                        },
                        |native| {
                            native
                                .expect("native runtime")
                                .expect("Redis build")
                                .expect("Redis session")
                        },
                    );
                assert!(reports.events().expect("reclamation events").is_empty());
                assert!(
                    matches!(server.finish(), Ok(Ok(()))),
                    "Redis peer completion"
                );
            },
        )
        .expect("spawn Redis peer");
    }
}

#[test]
fn mixed_close_drains() {
    const ARGUMENT_BYTES: usize = 300 * 1024;

    let mut wire = b"*4\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n0\r\n".to_vec();
    wire.extend_from_slice(format!("${ARGUMENT_BYTES}\r\n").as_bytes());
    wire.resize(wire.len() + ARGUMENT_BYTES, b'x');
    wire.extend_from_slice(b"\r\n");
    let bytes = wire.len();
    AcceptScript::with(
        move |peer| {
            let failed = peer.accept()?;
            failed.read_wait(Some(Duration::from_secs(1)))?;
            let mut buf = vec![0_u8; PING.len() + wire.len()];
            failed.read_exact(&mut buf)?;
            assert!(
                buf == [PING, wire.as_slice()].concat() || buf == [wire.as_slice(), PING].concat()
            );
            failed.shutdown(Shutdown::Both)?;
            let socket = peer.accept()?;
            pong_once(&socket)
        },
        |server| {
            let addr = server.addr();
            let config = Builder::new(settings::Capacities {
                connections: 1,
                admission_waiters: 2,
                inflight: 2,
                request_frame_bytes: 128,
                response_bytes: 128,
                response_values: 2,
                response_frame_bytes: 128,
                response_frame_values: 2,
            })
            .bulk(Bulk::new(1, bytes))
            .window(Positive::from_secs::<1>())
            .build()
            .expect("valid redis configuration");

            {
                let reports = topology::Prepared::try_from((config, addr))
                    .expect("Redis topology")
                    .run(
                        |rt| {
                            let redis = rt.root_client();

                            assert!(matches!(rt.drive(redis.wait_active()), Ok(Ok(()))));
                            let keys: [Vec<u8>; 0] = [];
                            let args = [vec![b'x'; ARGUMENT_BYTES]];
                            let result = rt.drive(Join::new(
                                redis.command::<(), _>(&[b"PING"]),
                                redis.eval::<i64>(&(b"return 1", &keys, &args)),
                            ));
                            let (direct, bulk) = result.expect("drive direct and bulk requests");
                            assert_committed_close(direct);
                            assert_committed_close(bulk);
                            assert!(matches!(rt.drive(redis.wait_active()), Ok(Ok(()))));
                            assert!(matches!(
                                rt.drive(redis.command::<(), _>(&[b"PING"])),
                                Ok(Ok(()))
                            ));
                        },
                        |native| {
                            native
                                .expect("native runtime")
                                .expect("Redis build")
                                .expect("Redis session")
                        },
                    );
                reports.events().expect("valid reclaim observations");
            };
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "finish Redis peer; Redis peer I/O"
            );
        },
    )
    .expect("spawn failing Redis peer");
}

#[test]
fn bulk_admission() {
    const CAPACITY: usize = 16 * 1024 * 1024;
    const ARGUMENT_BYTES: usize = 338_000;

    let mut wire = b"*4\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n0\r\n".to_vec();
    wire.extend_from_slice(format!("${ARGUMENT_BYTES}\r\n").as_bytes());
    wire.resize(wire.len() + ARGUMENT_BYTES, b'x');
    wire.extend_from_slice(b"\r\n");

    AcceptScript::with(
        move |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(Duration::from_secs(2)))?;
            let mut received = vec![0_u8; wire.len()];
            socket.read_exact(&mut received)?;
            assert_eq!(received, wire, "bulk frame must reach the wire");
            socket.write_all(b":1\r\n")?;
            let mut ping = [0_u8; PING.len()];
            socket.read_exact(&mut ping)?;
            assert_eq!(ping, PING, "capacity must return after the bulk frame");
            socket.write_all(b"+PONG\r\n")
        },
        |server| {
            let addr = server.addr();
            let config = Builder::new(settings::Capacities {
                connections: 1,
                admission_waiters: 1,
                inflight: 1,
                request_frame_bytes: 256 * 1024,
                response_bytes: 64,
                response_values: 1,
                response_frame_bytes: 64,
                response_frame_values: 1,
            })
            .bulk(Bulk::new(1, CAPACITY))
            .window(Positive::from_secs::<1>())
            .build()
            .expect("production-shaped redis configuration");

            {
                let reports = topology::Prepared::try_from((
                    config,
                    addr,
                ))
                    .expect("Redis topology")
                    .run(
                        |rt| {
                            let redis = rt.root_client();

                            assert!(matches!(rt.drive(redis.wait_active()), Ok(Ok(()))));
                            let keys: [Vec<u8>; 0] = [];
                            let args = [vec![b'x'; ARGUMENT_BYTES]];
                            let value = rt.drive(redis.eval::<i64>(&(b"return 1", &keys, &args)));
                            assert!(
                                matches!(value, Ok(Ok(1))),
                                "a frame past the direct limit must be admitted through the bulk buffer"
                            );
                            assert!(matches!(
                                rt.drive(redis.command::<(), _>(&[b"PING"])),
                                Ok(Ok(()))
                            ));
                        },
                        |native| {
                            native
                                .expect("native runtime")
                                .expect("Redis build")
                                .expect("Redis session")
                        },
                    );
                reports.events().expect("valid reclaim observations");
            };
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "finish Redis peer; Redis peer I/O"
            );
        },
    )
    .expect("spawn Redis peer");
}

#[test]
fn waiter_slot_reclaims() {
    use dope::core::driver::settings::claim;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener, service},
    };
    use dope_fiber::net::server;

    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
    let addr = bound.local_addr();
    let config = Builder::new(settings::Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight: 1,
        request_frame_bytes: 128,
        response_bytes: 128,
        response_values: 1,
        response_frame_bytes: 128,
        response_frame_values: 1,
    })
    .window(Positive::from_millis::<1_000>())
    .build()
    .expect("valid redis configuration");
    let init = (Plan::new().password("secret")).expect("authentication storage must allocate");
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let node = plan::Plan::<0>::new(config)
        .assemble::<Env, _, _, _>(
            snapshot,
            settings::DEFAULT_BACKOFF,
            settings::DEFAULT_BACKOFF_MAXIMUM,
            init,
        )
        .expect("Redis plan");
    let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<1>(), Identity);
    let layout = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<1>());
    let layout = claim::Needs::from_tree(&(&node, &layout))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    ().run(
        layout,
        (),
        (node, peer, bound, addr),
        &mut reports,
        |(node, peer, bound, addr), _, core| {
            let client::Node {
                config,
                set,
                plan,
                init,
            } = node;
            let mut parser = storage::Storage::default();
            let root = cartel_redis::Port::try_new(&config, &mut parser, &mut core.driver())
                .expect("Redis port");
            let root = pin!(root);
            let root = root.as_ref().get_ref();
            let host = root
                .try_bind::<Env, _, _, _>(&config, init, plan, set, &mut core.driver())
                .expect("Redis connector");
            let hash = HashState::new(&mut core.driver(), listener::Domain::DEFAULT);
            let port = peer
                .try_build(core.driver().storage())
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
                &mut core.driver(),
            )
            .expect("install peer");
            let peer = listener.handle();
            Session::run_for(core, connect::App::new(host, listener), GUARD, |rt| {
                let redis = rt.client(connect::App::connector);
                let mut io = fibers::TEST
                    .try_run(rt, peer.accept())
                    .expect("peer accept driver")
                    .ok()
                    .expect("peer connection");
                fibers::TEST
                    .try_run(
                        rt,
                        connect::expect(&mut io, b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n"),
                    )
                    .expect("AUTH request");
                let wait = redis.wait_active();
                let mut held = Box::pin(Task::new(wait));
                assert!(
                    rt.drive(fibers::TEST.poll_once(held.as_mut()))
                        .expect("poll original waiter")
                        .is_none(),
                    "readiness completed before the AUTH response"
                );
                assert!(matches!(
                    fibers::TEST.try_run(rt, redis.wait_active()),
                    Ok(Err(cartel_redis::Error::Wait(
                        dope::core::executor::task::wait::Error::QueueFull { capacity, .. }
                    ))) if capacity == dope::core::executor::task::wait::Capacity::new(1)
                ));
                drop(held);
                let mut wait = Box::pin(Task::new(redis.wait_active()));
                assert!(
                    rt.drive(fibers::TEST.poll_once(wait.as_mut()))
                        .expect("poll replacement waiter")
                        .is_none(),
                    "replacement waiter was not registered"
                );
                assert!(matches!(
                    fibers::TEST.try_run(rt, io.write_all(b"+OK\r\n")),
                    Ok(Ok(()))
                ));
                let result = fibers::TEST.try_run(rt, wait.as_mut());
                drop(wait);
                assert!(matches!(result, Ok(Ok(()))));
            })
            .expect("application session");
        },
        |native| native.expect("native runtime"),
    );
    reports.events().expect("valid reclaim observations");
}

#[test]
fn parser_waits_for_replies() {
    const REQUEST: &[u8] = b"*2\r\n$8\r\nSMEMBERS\r\n$3\r\nset\r\n";
    let config = Builder::new(settings::Capacities {
        connections: 2,
        admission_waiters: 2,
        inflight: 3,
        request_frame_bytes: 128,
        response_bytes: 128,
        response_values: 3,
        response_frame_bytes: 64,
        response_frame_values: 3,
    })
    .parser_lanes(1)
    .window(Positive::from_secs::<2>())
    .build()
    .expect("one parser lane with retained reply capacity");
    AcceptScript::with(
        |peer| {
            let left = peer.accept()?;
            let right = peer.accept()?;
            let mut sockets = [&left, &right];
            let first = first_request(&mut sockets, REQUEST, &mut [0; REQUEST.len()])?;
            let (a, b) = if first == 0 {
                (&left, &right)
            } else {
                (&right, &left)
            };
            b.read_wait(Some(GUARD))?;
            a.write_all(b"*2\r\n$3\r\none\r\n$3\r\nuno\r\n")?;
            for (socket, reply) in [
                (b, b"*2\r\n$3\r\ntwo\r\n$3\r\ndos\r\n".as_slice()),
                (a, b"*2\r\n$3\r\ntri\r\n$4\r\ntres\r\n".as_slice()),
            ] {
                let mut request = [0; REQUEST.len()];
                socket.read_exact(&mut request)?;
                assert_eq!(request, REQUEST);
                socket.write_all(reply)?;
            }
            pong_once(b)?;
            pong_once(a)
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |rt| {
                        let redis = rt.root_client();
                        {
                            let (a, b) = fibers::TEST
                                .try_run(rt, Join::new(redis.connection(), redis.connection()))
                                .expect("activate both connections");
                            assert!(a.is_ok() && b.is_ok());
                        }
                        let held = fibers::TEST
                            .try_run(
                                rt,
                                redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                            )
                            .expect("first array operation")
                            .ok()
                            .expect("first retained array");
                        assert!(held.iter().eq([[b"one".as_slice()], [b"uno".as_slice()]]));
                        let mut second = Box::pin(Task::new(
                            redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                        ));
                        assert!(
                            rt.drive(fibers::TEST.poll_once(second.as_mut()))
                                .expect("submit second array")
                                .is_none()
                        );
                        fibers::TEST
                            .try_pause(rt, Duration::from_millis(20))
                            .expect("retain the second decoded reply");
                        let mut third = Box::pin(Task::new(
                            redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]),
                        ));
                        assert!(
                            rt.drive(fibers::TEST.poll_once(third.as_mut()))
                                .expect("submit third array")
                                .is_none()
                        );
                        fibers::TEST
                            .try_pause(rt, Duration::from_millis(20))
                            .expect("drive parser backpressure");
                        assert!(
                            rt.drive(fibers::TEST.poll_once(second.as_mut()))
                                .expect("second pending")
                                .is_none()
                        );
                        assert!(
                            rt.drive(fibers::TEST.poll_once(third.as_mut()))
                                .expect("third pending")
                                .is_none()
                        );
                        drop(held);
                        {
                            let values = fibers::TEST.try_run(rt, second.as_mut());
                            drop(second);
                            let values = values
                                .expect("resume second array")
                                .ok()
                                .expect("second reply preserves its connection");
                            assert!(values.iter().eq([[b"two".as_slice()], [b"dos".as_slice()]]));
                            assert!(
                                rt.drive(fibers::TEST.poll_once(third.as_mut()))
                                    .expect("third waits for credit")
                                    .is_none()
                            );
                        }
                        {
                            let values = fibers::TEST.try_run(rt, third.as_mut());
                            drop(third);
                            let values = values
                                .expect("resume third array")
                                .ok()
                                .expect("third reply preserves FIFO");
                            assert!(
                                values
                                    .iter()
                                    .eq([[b"tri".as_slice()], [b"tres".as_slice()]])
                            );
                        }
                        let (a, b) = fibers::TEST
                            .try_run(
                                rt,
                                Join::new(
                                    redis.command::<(), _>(&[b"PING"]),
                                    redis.command::<(), _>(&[b"PING"]),
                                ),
                            )
                            .expect("reuse both original connections");
                        assert!(a.is_ok() && b.is_ok());
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
                    },
                );
            reports.events().expect("valid reclaim observations");
            assert!(
                matches!(server.finish(), Ok(Ok(()))),
                "Redis peer completion"
            );
        },
    )
    .expect("spawn Redis peer");
}
