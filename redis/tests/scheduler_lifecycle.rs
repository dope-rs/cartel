use crate::common::connect;
use cartel_redis::protocol::parser::storage;
use dope::core::client::provider::{Bind as _, Setup as _};
use dope::core::executor::{Build as _, session::PROPAGATE};
use dope::manifold::client::close::Reason;
use dope::manifold::network::listener::topology::Layout;
use dope_test::harness::peer;
use std::{net::Shutdown, time::Duration};

use cartel_redis::protocol::parser::frame::Plan;
use cartel_redis::{
    Error::{Closed, Protocol, Unavailable},
    client::{
        settings,
        settings::{Builder, Bulk},
    },
    protocol::{self, Line, Truncated},
    value::reply::{self, Failure::Control},
};
use common::{
    command::scripts::BULK_EVAL_PREFIX,
    session::{BASE, CAPACITIES, held::*},
    topology::{self, Prepared, ReplyError},
};
use dope::core::executor::task::{Join, Task};
use dope::{
    core::driver::route::Id, manifold::network::wire::Identity, manifold::timing::Throughput,
};
use dope_test::{
    fibers,
    harness::{GUARD, peer::AcceptScript},
    reclaim::Reports,
};
use o3::base::time::Positive;

pub mod common;

fn assert_committed_close<T, B>(result: Result<T, reply::Failure<cartel_redis::Error<'_>, B>>) {
    assert!(
        matches!(
            result,
            Err(Control(Closed(Reason::Remote | Reason::Transport)))
        ),
        "expected a remote or transport close for a saved request"
    );
}

#[test]
fn rejects_unsolicited_tail() -> Result<(), topology::ReplyError> {
    let config = topology::Prepared::config(BASE)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(GUARD))?;
            let mut request = [0; PING.len()];
            socket.exchange(&mut request, PING, b"+PONG\r\n+PO")?;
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
            topology::Prepared::session(config, server, |rt, redis, _| {
                let mut conn = fibers::TEST
                    .try_run(rt, redis.connection())
                    .expect("acquire connection")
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
                        Ok(Err(Control(Unavailable)))
                    ),
                    "an unsolicited partial response must not belong to the next request"
                );
            })
        },
    )?
    .map(|events| events.assert_empty())
}

#[test]
fn keeps_next_request() -> Result<(), ReplyError> {
    use dope::core::executor::task::time::sleep::Sleep;
    const CLIENT_ID: &[u8] = b"*2\r\n$6\r\nCLIENT\r\n$2\r\nID\r\n";
    const FRAMES: [[(&[u8], &[u8]); 2]; 5] = [
        [(PING, b"+PO"), (CLIENT_ID, b"NG\r\n:7\r\n")],
        [(PING, b"+PONG\r"), (CLIENT_ID, b"\n:7\r\n")],
        [(PING, b"$1"), (CLIENT_ID, b"2\r\nabcdefghijkl\r\n:7\r\n")],
        [(PING, b"$-00"), (CLIENT_ID, b"001\r\n:7\r\n")],
        [(PING, b"$12\r"), (CLIENT_ID, b"\nabcdefghijkl\r\n:7\r\n")],
    ];
    let config = Prepared::config(BASE)?;
    AcceptScript::with(
        |peer| peer.accept_in(Some(GUARD))?.replies(GUARD, FRAMES.as_flattened()),
        |server| Prepared::session(config, server, |rt, redis, timer| {
            fibers::TEST.try_run(rt, dope_fiber::fiber!('_ => async move {
                let mut conn = redis.connection().await.expect("lease connection");
                for _ in &FRAMES {
                    assert!(fibers::TEST.poll_once(conn.ping()).await.is_none());
                    Sleep::new(timer, Duration::from_millis(20)).expect("partial reply timer").await;
                    assert_eq!(conn.client_id().await.expect("next reply"), 7);
                }
            })).expect("drive partial replies");
        }),
    )?.map(|events| events.assert_empty())
}

#[test]
fn keeps_truncated_reply() -> Result<(), ReplyError> {
    Prepared::isolated::<true>(
        BASE,
        &[
            (&[b"PING"], PING, b"+PO"),
            (&[b"PING"], PING, b":1x"),
            (&[b"PING"], PING, b"$3\r\nx"),
        ],
        |(_, _, partial), node| {
            node.try_run(|rt, redis, _| {
                let result = fibers::TEST
                    .try_run(rt, redis.command::<(), _>(&[b"PING"]))
                    .expect("drive truncated response");
                let Err(Control(Protocol(protocol::Error::Truncated(cause)))) = result else {
                    panic!("expected truncated reply: {result:?}");
                };
                assert!(
                    match cause {
                        Truncated::Line {
                            kind,
                            start,
                            actual,
                        } => matches!(
                            (partial[0], kind, start.get(), actual.get()),
                            (b'+', Line::Status, 1, 3) | (b':', Line::Integer, 1, 3)
                        ),
                        Truncated::Bulk { actual, required } =>
                            (partial[0], actual.get(), required.get()) == (b'$', 5, 9),
                        _ => false,
                    },
                    "{partial:?} {cause:?}"
                );
            })
        },
    )
}

#[test]
fn mixed_close_drains() -> Result<(), topology::ReplyError<Error>> {
    const ARGUMENT_BYTES: usize = 300 * 1024;
    const BULK_LENGTH: &[u8] = b"307200\r\n";
    const WIRE_BYTES: usize = BULK_EVAL_PREFIX.len() + BULK_LENGTH.len() + ARGUMENT_BYTES + 2;

    let config = topology::Prepared::config(BASE.bulk(Bulk::new(1, WIRE_BYTES)))?;
    AcceptScript::with(
        |peer| {
            let failed = peer.accept()?;
            failed.read_wait(Some(Duration::from_secs(1)))?;
            let mut buf = vec![0; PING.len() + WIRE_BYTES];
            failed.read_exact(&mut buf)?;
            let argument = buf
                .strip_prefix(PING)
                .or_else(|| buf.strip_suffix(PING))
                .and_then(|wire| wire.strip_prefix(BULK_EVAL_PREFIX))
                .and_then(|wire| wire.strip_prefix(BULK_LENGTH))
                .and_then(|wire| wire.strip_suffix(b"\r\n"))
                .expect("pipelined PING and bulk EVAL framing");
            assert!(argument.iter().all(|&byte| byte == b'x'));
            failed.shutdown(Shutdown::Both)?;
            let socket = peer.accept()?;
            socket.pong()
        },
        |server| {
            topology::Prepared::session(config, server, |rt, redis, _| {
                assert!(matches!(rt.drive((), redis.wait_active()), Ok(Ok(()))));
                let keys: [Vec<u8>; 0] = [];
                let args = [vec![b'x'; ARGUMENT_BYTES]];
                let result = rt.drive(
                    (),
                    Join::new(
                        redis.command::<(), _>(&[b"PING"]),
                        redis.eval::<i64>(&(b"return 1", &keys, &args)),
                    ),
                );
                let (direct, bulk) = result.expect("drive direct and bulk requests");
                assert_committed_close(direct);
                assert_committed_close(bulk);
                assert!(matches!(rt.drive((), redis.wait_active()), Ok(Ok(()))));
                assert!(matches!(
                    rt.drive((), redis.command::<(), _>(&[b"PING"])),
                    Ok(Ok(()))
                ));
            })
        },
    )?
    .map(drop)
}

#[test]
fn waiter_slot_reclaims() {
    use dope::core::driver::settings::claim;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener},
    };
    use dope_fiber::net::server;

    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
    let addr = bound.local_addr();
    let config = Builder::new(settings::Capacities {
        admission_waiters: 1,
        inflight: 1,
        response_values: 1,
        response_frame_values: 1,
        ..CAPACITIES
    })
    .window(Positive::from_millis::<1_000>())
    .build()
    .expect("valid redis configuration");
    let init = (Plan::new().password("secret")).expect("authentication storage must allocate");
    let node = topology::Prepared::try_node(config, addr, init).expect("Redis plan");
    let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<1>(), Identity);
    let layout = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<1>());
    let layout = claim::Needs::from_tree(&(&node, &layout))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    ().run(
        layout,
        (),
        (node, peer, bound),
        &mut reports,
        |(node, peer, bound), _, core| {
            let mut parser = storage::Storage::default();
            let (port, node) = node
                .prepare(&mut parser, core.driver())
                .expect("Redis port");
            let host = port.bind(node, core.driver()).expect("Redis connector");
            let port = peer
                .try_build(core.driver().storage())
                .expect("peer storage");
            let watch = listener::Watch::new();
            let app = connect::App::try_listen::<1>(host, &port, bound, &watch, core.driver())
                .expect("install peer");
            let peer = app.listener.handle();
            PROPAGATE
                .run(core, app, GUARD, |rt| {
                    let redis = rt.client(connect::App::connector);
                    let mut io = fibers::TEST
                        .try_run(rt, peer.accept())
                        .expect("peer accept driver")
                        .ok()
                        .expect("peer connection");
                    let read = fibers::TEST
                        .try_run(rt, connect::Request(connect::PASSWORD).try_read(&mut io));
                    assert!(matches!(read, Ok(Ok(()))), "AUTH request");
                    let wait = redis.wait_active();
                    let mut held = Box::pin(Task::new(wait));
                    assert!(
                        rt.drive((), fibers::TEST.poll_once(held.as_mut()))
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
                        rt.drive((), fibers::TEST.poll_once(wait.as_mut()))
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
fn parser_waits_for_replies() -> Result<(), topology::ReplyError<Error>> {
    use common::command::list::MEMBERS;
    let config = Builder::new(settings::Capacities {
        connections: 2,
        inflight: 3,
        response_values: 3,
        response_frame_bytes: 64,
        response_frame_values: 3,
        ..CAPACITIES
    })
    .parser_lanes(1)
    .window(Positive::from_secs::<2>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let left = peer.accept()?;
            let right = peer.accept()?;
            let [a, b] =
                connect::Request(MEMBERS).first([&left, &right], &mut [0; MEMBERS.len()])?;
            b.read_wait(Some(GUARD))?;
            a.write_all(b"*2\r\n$3\r\none\r\n$3\r\nuno\r\n")?;
            for (socket, reply) in [
                (b, b"*2\r\n$3\r\ntwo\r\n$3\r\ndos\r\n".as_slice()),
                (a, b"*2\r\n$3\r\ntri\r\n$4\r\ntres\r\n".as_slice()),
            ] {
                socket.exchange(&mut [0; MEMBERS.len()], MEMBERS, reply)?;
            }
            b.pong()?;
            a.pong()?;
            let [closed, live] =
                connect::Request(MEMBERS).first([a, b], &mut [0; MEMBERS.len()])?;
            closed.write_all(b"*1\r\n*1\r\n")?;
            closed.shutdown(Shutdown::Write)?;
            live.replies(GUARD, &[(MEMBERS, b"*1\r\n$1\r\nx\r\n")])?;
            Ok(())
        },
        |server| {
            topology::Prepared::session(config, server, |rt, redis, _| {
                {
                    let (a, b) = fibers::TEST
                        .try_run(rt, Join::new(redis.connection(), redis.connection()))
                        .expect("activate both connections");
                    assert!(a.is_ok() && b.is_ok());
                }
                let held = fibers::TEST
                    .try_run(rt, redis.smembers(b"set"))
                    .expect("first array operation")
                    .expect("first retained array");
                assert!(held.iter().eq([[b"one".as_slice()], [b"uno".as_slice()]]));
                let mut second = Box::pin(Task::new(redis.smembers(b"set")));
                assert!(
                    rt.drive((), fibers::TEST.poll_once(second.as_mut()))
                        .expect("submit second array")
                        .is_none()
                );
                fibers::TEST
                    .try_pause(rt, Duration::from_millis(20))
                    .expect("retain the second decoded reply");
                let mut third = Box::pin(Task::new(redis.smembers(b"set")));
                assert!(
                    rt.drive((), fibers::TEST.poll_once(third.as_mut()))
                        .expect("submit third array")
                        .is_none()
                );
                fibers::TEST
                    .try_pause(rt, Duration::from_millis(20))
                    .expect("drive parser backpressure");
                assert!(
                    rt.drive((), fibers::TEST.poll_once(second.as_mut()))
                        .expect("second pending")
                        .is_none()
                );
                assert!(
                    rt.drive((), fibers::TEST.poll_once(third.as_mut()))
                        .expect("third pending")
                        .is_none()
                );
                drop(held);
                {
                    let values = fibers::TEST.try_run(rt, second.as_mut());
                    drop(second);
                    let values = values
                        .expect("resume second array")
                        .expect("second reply preserves its connection");
                    assert!(values.iter().eq([[b"two".as_slice()], [b"dos".as_slice()]]));
                    assert!(
                        rt.drive((), fibers::TEST.poll_once(third.as_mut()))
                            .expect("third waits for credit")
                            .is_none()
                    );
                }
                {
                    let values = fibers::TEST.try_run(rt, third.as_mut());
                    drop(third);
                    let values = values
                        .expect("resume third array")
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
                let partial = fibers::TEST.try_run(rt, redis.smembers(b"set"));
                assert!(matches!(
                    partial,
                    Ok(Err(Control(Protocol(protocol::Error::Truncated(Truncated::Value {
                        offset, depth, remaining,
                    }))))) if (offset.get(), depth.get(), remaining.get()) == (8, 2, 1)
                ));
                let values = fibers::TEST
                    .try_run(rt, redis.smembers(b"set"))
                    .expect("drive live connection")
                    .expect("reuse parser lane");
                assert!(values.iter().eq([[b"x".as_slice()]]));
            })
        },
    )?
    .map(drop)
}
