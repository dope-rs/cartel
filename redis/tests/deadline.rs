use crate::common::{Probe as _, connect::Request};
use cartel_redis::client::ops::{Hashes, Keys, Server, Strings};
use cartel_redis::{
    Error, RequestPhase, request,
    value::reply::{self, Failure::Control},
};
use dope_fiber::{
    session::Drive as _,
    task::{Join, Task},
};
use std::{iter, net::SocketAddr, num::NonZero, pin::pin, time::Duration};

use cartel_redis::client::settings::{self, Builder};
use common::{
    session::{
        BASE,
        deadline::*,
        held::{self, PING, Socket as _},
    },
    topology::{Prepared, ReplyError},
};
use dope_test::{
    harness::{
        GUARD,
        peer::{self, AcceptScript},
    },
    turn,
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
    Prepared::try_from((config, SocketAddr::from(([127, 0, 0, 1], 0))))
        .expect("Redis topology")
        .try_run(|runtime, redis, timer| {
            assert!(matches!(
                runtime.drive((), redis.set_ttl::<()>(b"k", b"v", b"EX", NonZero::<u64>::MIN)),
                Ok(Err(Control(Error::RequestTimeout(timeout))))
                    if timeout.phase() == RequestPhase::Admission
            ));
            let acquired = runtime
                .drive((), redis.acquire())
                .expect("frame drive")
                .unwrap_or_else(|e| panic!("request frame: {:?}", e.diagnostic()));
            turn::TEST
                .try_pause(runtime, Duration::from_millis(10))
                .expect("original deadline fires");
            let mut command = pin!(Task::new(acquired.command::<(), _>(&[b"PING"])));
            assert!(matches!(
                runtime.drive((), turn::TEST.poll_once(command.as_mut())),
                Ok(Some(Err(Control(Error::RequestTimeout(timeout)))))
                    if timeout.phase() == RequestPhase::Admission
            ));
            let mut acquire = pin!(Task::new(redis.connection()));
            let mut alarms = Vec::new();
            assert!(matches!(
                Prepared::saturated(runtime, acquire.as_mut(), &mut alarms),
                Ok(Err(Error::RequestTimeout(timeout))) if timeout.phase() == RequestPhase::Lease
            ));
            alarms.extend(iter::from_fn(|| timer.try_alarm().ok()));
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
            let empty = Prepared::ok(runtime.drive((), hmget).expect("drive empty fields"));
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
                Ok(Err(Control(Error::Request(request::Error::Items {
                    declared: 2,
                    actual: 1,
                }))))
            ));
            assert!(matches!(
                runtime.drive((), ping),
                Ok(Err(Control(Error::Deadline(Exhausted::Slots))))
            ));
        })
        .expect("valid reclaim observations")
        .assert_empty();
}

#[test]
fn detached_blocks_lease() -> Result<(), ReplyError> {
    let config = Prepared::config(BASE.window(Positive::from_millis::<10>()))?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(Duration::from_secs(1)))?;
            assert_ne!(socket.read(&mut [0; 128])?, 0);
            socket.wait_closed()
        },
        |server| {
            Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let ping = redis.command::<(), _>(&[b"PING"]);
                assert!(matches!(runtime.drive((), turn::TEST.poll_once(ping)), Ok(None)));
                assert!(matches!(
                    runtime.drive((), redis.connection()),
                    Ok(Err(Error::RequestTimeout(timeout))) if timeout.phase() == RequestPhase::Lease
                ));
            })
        },
    )?
    .map(drop)
}

#[test]
fn timeout_reconnects() -> Result<(), ReplyError> {
    let config = Prepared::config(BASE.window(Positive::from_millis::<10>()))?;
    for leased in [false, true] {
        AcceptScript::with(
            |peer| {
                let timeout = Some(Duration::from_secs(1));
                let first = peer.accept_in(timeout)?;
                first.read_wait(timeout)?;
                let mut buf = [0_u8; 128];
                assert_ne!(first.read(&mut buf)?, 0);
                let next = peer.accept_in(timeout)?;
                next.read_wait(timeout)?;
                let _ = first.write_all(b"-ERR stale generation\r\n");
                assert_ne!(next.read(&mut buf)?, 0);
                next.write_all(b"+PONG\r\n")
            },
            |server| {
                Prepared::session(config, server, |runtime, redis, _| {
                    assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                    let mut old =
                        leased.then(|| Prepared::lease(runtime, redis).expect("active lease"));
                    let result = match &mut old {
                        Some(conn) => runtime.drive((), conn.command::<(), _>(&[b"PING"])),
                        None => runtime.drive((), redis.command::<(), _>(&[b"PING"])),
                    };
                    assert!(matches!(
                        result,
                        Ok(Err(Control(Error::RequestTimeout(timeout))))
                            if timeout.phase() == RequestPhase::Response
                    ));
                    assert!(matches!(
                        turn::TEST.try_run(runtime, redis.wait_active()),
                        Ok(Ok(()))
                    ));
                    if let Some(mut retired) = old {
                        let mut next = Prepared::lease(runtime, redis).expect("replacement lease");
                        assert!(matches!(
                            runtime.drive((), retired.command::<(), _>(&[b"PING"])),
                            Ok(Err(Control(Error::Unavailable)))
                        ));
                        drop(retired);
                        let ping = next.command::<(), _>(&[b"PING"]);
                        Prepared::ok(runtime.drive((), ping).expect("drive replacement lease"));
                    } else {
                        let ping = pin!(Task::new(redis.command::<(), _>(&[b"PING"])));
                        let result = Prepared::saturated(runtime, ping, &mut Vec::new());
                        Prepared::ok(result.expect("drive replacement command"));
                    }
                })
            },
        )??;
    }
    Ok(())
}

#[test]
fn timeout_keeps_new_lease() -> Result<(), ReplyError<held::Error>> {
    let config = Prepared::config(BASE.window(Positive::from_millis::<100>()))?;
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(GUARD))?;
            socket.exchange(&mut [0; PING.len()], PING, b"-ERR completed\r\n")?;
            socket.pong()
        },
        |server| {
            Prepared::session(config, server, |runtime, redis, _| {
                assert!(matches!(runtime.drive((), redis.wait_active()), Ok(Ok(()))));
                let mut old = pin!(Task::new(redis.command::<(), _>(&[b"PING"])));
                assert!(matches!(
                    runtime.drive((), turn::TEST.poll_once(old.as_mut())),
                    Ok(None)
                ));
                let mut lease = turn::TEST
                    .try_run(runtime, redis.connection())
                    .expect("drive replacement lease")
                    .unwrap_or_else(|e| {
                        panic!(
                            "completed reply releases connection order: {:?}",
                            e.diagnostic()
                        )
                    });
                turn::TEST
                    .try_pause(runtime, Duration::from_millis(200))
                    .expect("expire completed command");
                assert!(matches!(
                    turn::TEST.try_run(runtime, old.as_mut()),
                    Ok(Err(Control(Error::RequestTimeout(timeout))))
                        if timeout.phase() == RequestPhase::Response
                ));
                assert!(
                    matches!(
                        turn::TEST.try_run(runtime, lease.command::<(), _>(&[b"PING"])),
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
fn release_wakes_waiters() -> Result<(), ReplyError> {
    let config = Prepared::config(Builder::new(PAIR).window(Positive::from_secs::<1>()))?;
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
            Prepared::session(config, server, |runtime, redis, _| {
                let held = (
                    Prepared::lease(runtime, redis).expect("first lease"),
                    Prepared::lease(runtime, redis).expect("second lease"),
                );
                let joined = Join::new(redis.command::<(), _>(&[b"PING"]), redis.connection());
                let result = runtime.drive((), Release::new(joined, held));
                let (ping, lease) = result.expect("drive released waiters");
                assert!(ping.is_ok(), "released request must complete");
                assert!(lease.is_ok(), "released lease must wake its waiter");
            })
        },
    )?
    .map(drop)
}

#[test]
fn idle_lease_remains() -> Result<(), ReplyError> {
    let config = Builder::new(settings::Capacities {
        admission_waiters: 1,
        ..PAIR
    })
    .window(Positive::from_secs::<1>());
    let config = Prepared::config(config)?;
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
            Prepared::session(config, server, |runtime, redis, _| {
                let mut blocked = Prepared::lease(runtime, redis).expect("blocked lease");
                let mut idle = Prepared::lease(runtime, redis).expect("idle lease");
                assert!(matches!(runtime.drive((), idle.ping()), Ok(Ok(()))));
                let ping = blocked.command::<(), _>(&[b"PING"]);
                assert!(matches!(
                    runtime.drive((), turn::TEST.poll_once(ping)),
                    Ok(None)
                ));
                drop(blocked);
                drop(idle);
                let mut leases = [None, None];
                for held in &mut leases {
                    let mut conn = Prepared::lease(runtime, redis).expect("released lease");
                    assert!(matches!(runtime.drive((), conn.ping()), Ok(Ok(()))));
                    *held = Some(conn);
                }
            })
        },
    )?
    .map(drop)
}
