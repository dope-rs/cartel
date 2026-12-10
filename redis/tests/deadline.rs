use crate::common::connect::Request;
use cartel_redis::{request, value::reply};
use std::{iter, net::SocketAddr, num::NonZero, pin::pin, time::Duration};

use cartel_redis::client::settings::{self, Builder};
use common::{
    session::{
        BASE, CAPACITIES,
        deadline::*,
        held::{self, PING, Socket as _},
    },
    topology,
};
use dope::core::executor::task::{Join, PollFn, Task};
use dope_test::{
    fibers,
    harness::{
        GUARD,
        peer::{self, AcceptScript},
    },
};
use o3::base::time::Positive;

pub mod common;

#[test]
fn waits_expire() {
    use dope::core::driver::schedule::clock::timer::Exhausted;

    let config = BASE
        .window(Positive::from_millis::<5>())
        .build()
        .expect("valid redis configuration");
    topology::Prepared::try_from((config, SocketAddr::from(([127, 0, 0, 1], 0))))
        .expect("Redis topology")
        .try_run(|runtime, redis, timer| {
            assert!(matches!(
                runtime.drive((), redis.set_ttl::<()>(b"k", b"v", b"EX", NonZero::<u64>::MIN)),
                Ok(Err(reply::Failure::Control(
                    cartel_redis::Error::RequestTimeout(timeout)
                )))
                    if timeout.phase() == cartel_redis::RequestPhase::Admission
            ));
            let acquired = runtime
                .drive((), redis.acquire())
                .expect("frame drive")
                .expect("request frame");
            fibers::TEST
                .try_pause(runtime, Duration::from_millis(10))
                .expect("original deadline fires");
            let mut command = pin!(Task::new(acquired.command::<(), _>(&[b"PING"])));
            assert!(matches!(
                runtime.drive((), fibers::TEST.poll_once(command.as_mut())),
                Ok(Some(Err(reply::Failure::Control(
                    cartel_redis::Error::RequestTimeout(timeout)
                )))) if timeout.phase() == cartel_redis::RequestPhase::Admission
            ));
            let mut acquire = pin!(Task::new(redis.connection()));
            let mut alarms = Vec::new();
            let reserve = || iter::from_fn(move || timer.try_alarm().ok());
            let result = runtime.drive(
                (),
                PollFn::new(|context| {
                    alarms.extend(reserve());
                    let poll = context.poll(acquire.as_mut());
                    if poll.is_ready() {
                        alarms.push(timer.try_alarm().expect("completed lease timer"));
                    }
                    poll
                }),
            );
            assert!(matches!(
                result,
                Ok(Err(cartel_redis::Error::RequestTimeout(timeout)))
                    if timeout.phase() == cartel_redis::RequestPhase::Lease
            ));
            alarms.extend(reserve());
            let del = redis.del(&[]);
            let mset = redis.mset(&[]);
            let hmget = redis.hmget(b"key", &[]);
            let invalid = redis.sequence::<u64, _, 2>(
                &[b"HSET", b"key"],
                2,
                [[b"field", b"value"]].into_iter(),
            );
            let ping = redis.command::<(), _>(&[b"PING"]);
            assert!(matches!(runtime.drive((), del), Ok(Ok(0))));
            assert!(matches!(runtime.drive((), mset), Ok(Ok(()))));
            let empty = runtime
                .drive((), hmget)
                .expect("driver")
                .expect("empty fields");
            assert_eq!(empty.iter().next(), None);
            assert!(matches!(
                empty.try_array::<1>(),
                Err(reply::Decode::ArrayLength {
                    expected: 1,
                    actual: 0
                })
            ));
            assert!(matches!(
                runtime.drive((), invalid),
                Ok(Err(reply::Failure::Control(cartel_redis::Error::Request(
                    request::Error::Items {
                        declared: 2,
                        actual: 1,
                    }
                ))))
            ));
            assert!(matches!(
                runtime.drive((), ping),
                Ok(Err(reply::Failure::Control(cartel_redis::Error::Deadline(
                    Exhausted::Slots
                ))))
            ));
        })
        .expect("valid reclaim observations")
        .assert_empty();
}

#[test]
fn detached_blocks_lease() -> Result<(), topology::ReplyError> {
    let config = BASE.window(Positive::from_millis::<10>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(Duration::from_secs(1)))?;
            assert_ne!(socket.read(&mut [0; 128])?, 0);
            socket.wait_closed()
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                assert!(
                    matches!(
                        runtime.drive(
                            (),
                            fibers::TEST.poll_once(redis.command::<(), _>(&[b"PING"]))
                        ),
                        Ok(None)
                    ),
                    "command completed before it could be detached"
                );
                assert!(matches!(
                    runtime.drive((), redis.connection()),
                    Ok(Err(cartel_redis::Error::RequestTimeout(timeout)))
                        if timeout.phase() == cartel_redis::RequestPhase::Lease
                ));
            })
        },
    )?
    .map(drop)
}

#[test]
fn pool_timeout_reconnects() -> Result<(), topology::ReplyError> {
    let config = BASE.window(Positive::from_millis::<10>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| peer.recover(),
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                assert!(matches!(
                    runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                    Ok(Err(reply::Failure::Control(
                        cartel_redis::Error::RequestTimeout(timeout)
                    )))
                        if timeout.phase() == cartel_redis::RequestPhase::Response
                ));
                assert!(
                    matches!(
                        fibers::TEST.try_run(runtime, redis.wait_active()),
                        Ok(Ok(()))
                    ),
                    "replacement connection becomes active"
                );
                let mut ping = pin!(Task::new(redis.command::<(), _>(&[b"PING"])));
                let mut alarms = Vec::new();
                let result = runtime.drive(
                    (),
                    PollFn::new(|context| {
                        let timer = context.driver().driver_ref().timer();
                        while let Ok(alarm) = timer.try_alarm() {
                            alarms.push(alarm);
                        }
                        let poll = context.poll(ping.as_mut());
                        if poll.is_ready() {
                            assert!(timer.try_alarm().is_ok(), "completed command timer");
                        }
                        poll
                    }),
                );
                assert!(
                    matches!(result, Ok(Ok(()))),
                    "replacement connection serves the command"
                );
            })
        },
    )?
    .map(drop)
}

#[test]
fn timeout_keeps_new_lease() -> Result<(), topology::ReplyError<held::Error>> {
    let config = BASE.window(Positive::from_millis::<100>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(GUARD))?;
            socket.exchange(&mut [0; PING.len()], PING, b"-ERR completed\r\n")?;
            socket.pong()
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let mut old = Box::pin(Task::new(redis.command::<(), _>(&[b"PING"])));
                assert!(
                    runtime
                        .drive((), fibers::TEST.poll_once(old.as_mut()))
                        .expect("submit pooled command")
                        .is_none()
                );
                let mut lease = fibers::TEST
                    .try_run(runtime, redis.connection())
                    .expect("drive replacement lease")
                    .expect("completed reply releases connection order");
                fibers::TEST
                    .try_pause(runtime, Duration::from_millis(200))
                    .expect("expire completed command");
                assert!(matches!(
                    fibers::TEST.try_run(runtime, old.as_mut()),
                    Ok(Err(reply::Failure::Control(
                        cartel_redis::Error::RequestTimeout(timeout)
                    ))) if timeout.phase() == cartel_redis::RequestPhase::Response
                ));
                assert!(
                    matches!(
                        fibers::TEST.try_run(runtime, lease.command::<(), _>(&[b"PING"])),
                        Ok(Ok(()))
                    ),
                    "completed pooled timeout preserves the new lease"
                );
            })
        },
    )?
    .map(drop)
}

#[test]
fn lease_timeout_reconnects() -> Result<(), topology::ReplyError> {
    let config = BASE.window(Positive::from_millis::<10>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| peer.recover(),
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let mut conn = runtime
                    .drive((), redis.connection())
                    .expect("drive active connection")
                    .expect("lease active connection");
                assert!(matches!(
                    runtime.drive((), conn.command::<(), _>(&[b"PING"])),
                    Ok(Err(reply::Failure::Control(
                        cartel_redis::Error::RequestTimeout(timeout)
                    )))
                        if timeout.phase() == cartel_redis::RequestPhase::Response
                ));
                assert!(
                    matches!(
                        fibers::TEST.try_run(runtime, redis.wait_active()),
                        Ok(Ok(()))
                    ),
                    "replacement connection becomes active"
                );
                let mut next = runtime
                    .drive((), redis.connection())
                    .expect("drive replacement lease")
                    .expect("lease replacement generation");
                assert!(matches!(
                    runtime.drive((), conn.command::<(), _>(&[b"PING"])),
                    Ok(Err(reply::Failure::Control(
                        cartel_redis::Error::Unavailable
                    )))
                ));
                drop(conn);
                assert!(
                    matches!(
                        runtime.drive((), next.command::<(), _>(&[b"PING"])),
                        Ok(Ok(()))
                    ),
                    "dropping the retired lease preserves the replacement lease"
                );
            })
        },
    )?
    .map(drop)
}

#[test]
fn release_wakes_waiters() -> Result<(), topology::ReplyError> {
    let config = Builder::new(settings::Capacities {
        connections: 2,
        response_bytes: 256,
        response_frame_values: 1,
        ..CAPACITIES
    })
    .window(Positive::from_secs::<1>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let timeout = Some(Duration::from_secs(1));
            let sockets = [peer.accept_in(timeout)?, peer.accept_in(timeout)?];
            let [first, _] = Request(PING).first(sockets.each_ref(), &mut [0; PING.len()])?;
            first.write_all(b"+PONG\r\n")?;
            for socket in &sockets {
                socket.read_wait(Some(Duration::from_millis(500)))?;
                socket.wait_closed()?;
            }
            Ok::<_, peer::Error>(())
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                let first = runtime
                    .drive((), redis.connection())
                    .expect("drive first connection")
                    .expect("lease first connection");
                let second = runtime
                    .drive((), redis.connection())
                    .expect("drive second connection")
                    .expect("lease second connection");
                let joined = Join::new(redis.command::<(), _>(&[b"PING"]), redis.connection());
                let result = runtime.drive((), Release::new(joined, (first, second)));
                let (ping, lease) = result.expect("drive released waiters");
                assert!(ping.is_ok(), "released request must complete");
                assert!(lease.is_ok(), "released lease must wake its waiter");
            })
        },
    )?
    .map(drop)
}

#[test]
fn idle_lease_remains() -> Result<(), topology::ReplyError> {
    let config = Builder::new(settings::Capacities {
        connections: 2,
        admission_waiters: 1,
        response_bytes: 256,
        response_frame_values: 1,
        ..CAPACITIES
    })
    .window(Positive::from_secs::<1>());
    let config = topology::Prepared::config(config)?;
    AcceptScript::with(
        |peer| {
            let timeout = Some(Duration::from_secs(1));
            let sockets = [peer.accept_in(timeout)?, peer.accept_in(timeout)?];
            let mut buf = [0; PING.len()];
            let [idle, busy] = Request(PING).first(sockets.each_ref(), &mut buf)?;
            let pong = b"+PONG\r\n".as_slice();
            idle.write_all(pong)?;
            busy.read_wait(timeout)?;
            busy.read_exact(&mut buf)?;
            assert_eq!(buf, PING);
            idle.replies(GUARD, &[(PING, pong)])?;
            busy.write_all(pong)?;
            busy.replies(GUARD, &[(PING, pong)])
        },
        |server| {
            topology::Prepared::session(config, server, |runtime, redis, _| {
                let mut blocked = runtime
                    .drive((), redis.connection())
                    .expect("drive blocked connection")
                    .expect("lease blocked connection");
                let mut idle = runtime
                    .drive((), redis.connection())
                    .expect("drive idle connection")
                    .expect("lease idle connection");
                assert!(matches!(runtime.drive((), idle.ping()), Ok(Ok(()))));
                assert!(
                    matches!(
                        runtime.drive(
                            (),
                            fibers::TEST.poll_once(blocked.command::<(), _>(&[b"PING"]))
                        ),
                        Ok(None)
                    ),
                    "leased command completed before detachment"
                );
                drop(blocked);
                drop(idle);
                let mut leases = [None, None];
                for held in &mut leases {
                    let mut conn = runtime
                        .drive((), redis.connection())
                        .expect("drive released connection")
                        .expect("lease released connection");
                    assert!(matches!(runtime.drive((), conn.ping()), Ok(Ok(()))));
                    *held = Some(conn);
                }
            })
        },
    )?
    .map(drop)
}
