use crate::common::{Probe as _, connect};
use cartel_redis::client::ops::{Server, Sets};
use dope::manifold::client::close::Reason;
use dope_fiber::{
    session::Drive as _,
    task::{Join, Task},
};
use dope_test::harness::peer;
use std::{net::Shutdown, time::Duration};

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
use dope_test::{
    harness::{GUARD, peer::AcceptScript},
    turn,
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
                let mut conn = turn::TEST
                    .try_run(rt, redis.connection())
                    .expect("acquire connection")
                    .unwrap_or_else(|e| panic!("lease connection: {:?}", e.diagnostic()));
                assert!(matches!(
                    turn::TEST.try_run(rt, conn.command::<(), _>(&[b"PING"])),
                    Ok(Ok(()))
                ));
                turn::TEST
                    .try_pause(rt, Duration::from_millis(20))
                    .expect("process unsolicited partial response");
                assert!(
                    matches!(
                        turn::TEST.try_run(rt, conn.command::<(), _>(&[b"PING"])),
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
    use dope_fiber::task::time::sleep::Sleep;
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
            turn::TEST.try_run(rt, dope_fiber::fiber!('_ => async move {
                let mut conn = redis.connection().await
                    .unwrap_or_else(|e| panic!("lease connection: {:?}", e.diagnostic()));
                for _ in &FRAMES {
                    assert!(turn::TEST.poll_once(conn.ping()).await.is_none());
                    Sleep::new(timer, Duration::from_millis(20)).expect("partial reply timer").await;
                    assert_eq!(Prepared::ok(conn.client_id().await), 7);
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
                let result = turn::TEST
                    .try_run(rt, redis.command::<(), _>(&[b"PING"]))
                    .expect("drive truncated response");
                let Err(Control(Protocol(protocol::Error::Truncated(cause)))) = result else {
                    panic!(
                        "expected truncated reply: {:?}",
                        result.as_ref().map_err(reply::Failure::diagnostic)
                    );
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
                    let (a, b) = turn::TEST
                        .try_run(rt, Join::new(redis.connection(), redis.connection()))
                        .expect("activate both connections");
                    assert!(a.is_ok() && b.is_ok());
                }
                let held = Prepared::ok(
                    turn::TEST
                        .try_run(rt, redis.smembers(b"set"))
                        .expect("first array"),
                );
                assert!(held.iter().eq([[b"one".as_slice()], [b"uno".as_slice()]]));
                let [mut second, mut third] = ["second array", "third array"].map(|label| {
                    let mut task = Box::pin(Task::new(redis.smembers(b"set")));
                    assert!(
                        matches!(rt.drive((), turn::TEST.poll_once(task.as_mut())), Ok(None)),
                        "{label}"
                    );
                    turn::TEST
                        .try_pause(rt, Duration::from_millis(20))
                        .expect(label);
                    task
                });
                for task in [&mut second, &mut third] {
                    assert!(matches!(
                        rt.drive((), turn::TEST.poll_once(task.as_mut())),
                        Ok(None)
                    ));
                }
                drop(held);
                {
                    let values = turn::TEST.try_run(rt, second.as_mut());
                    drop(second);
                    let values = Prepared::ok(values.expect("resume second array"));
                    assert!(values.iter().eq([[b"two".as_slice()], [b"dos".as_slice()]]));
                    assert!(
                        rt.drive((), turn::TEST.poll_once(third.as_mut()))
                            .expect("third waits for credit")
                            .is_none()
                    );
                }
                {
                    let values = turn::TEST.try_run(rt, third.as_mut());
                    drop(third);
                    let values = Prepared::ok(values.expect("resume third array"));
                    assert!(
                        values
                            .iter()
                            .eq([[b"tri".as_slice()], [b"tres".as_slice()]])
                    );
                }
                let (a, b) = turn::TEST
                    .try_run(
                        rt,
                        Join::new(
                            redis.command::<(), _>(&[b"PING"]),
                            redis.command::<(), _>(&[b"PING"]),
                        ),
                    )
                    .expect("reuse both original connections");
                assert!(a.is_ok() && b.is_ok());
                let partial = turn::TEST.try_run(rt, redis.smembers(b"set"));
                assert!(matches!(
                    partial,
                    Ok(Err(Control(Protocol(protocol::Error::Truncated(Truncated::Value {
                        offset, depth, remaining,
                    }))))) if (offset.get(), depth.get(), remaining.get()) == (8, 2, 1)
                ));
                let values = Prepared::ok(
                    turn::TEST
                        .try_run(rt, redis.smembers(b"set"))
                        .expect("reuse parser lane"),
                );
                assert!(values.iter().eq([[b"x".as_slice()]]));
            })
        },
    )?
    .map(drop)
}
