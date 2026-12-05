use crate::common::connect::Request;
use cartel_redis::value::reply;
use std::{net::SocketAddr, pin::pin, time::Duration};

use cartel_redis::client::settings::{self, Builder};
use common::{
    session::{
        BASE, CAPACITIES,
        deadline::*,
        held::{PING, Socket as _},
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
    let config = BASE
        .window(Positive::from_millis::<5>())
        .build()
        .expect("valid redis configuration");
    let reports = topology::Prepared::try_from((config, SocketAddr::from(([127, 0, 0, 1], 0))))
        .expect("Redis topology")
        .run(
            |runtime| {
                let redis = runtime.root_client();

                assert!(matches!(
                    runtime.drive(redis.command::<(), _>(&[b"PING"])),
                    Ok(Err(reply::Failure::Control(
                        cartel_redis::Error::RequestTimeout(timeout)
                    )))
                        if timeout.phase() == cartel_redis::RequestPhase::Admission
                ));
                let acquired = runtime
                    .drive(redis.acquire())
                    .expect("frame drive")
                    .ok()
                    .expect("request frame");
                fibers::TEST
                    .try_pause(runtime, Duration::from_millis(10))
                    .expect("original deadline fires");
                let mut command = pin!(Task::new(acquired.command::<(), _>(&[b"PING"])));
                assert!(matches!(
                    runtime.drive(fibers::TEST.poll_once(command.as_mut())),
                    Ok(Some(Err(reply::Failure::Control(
                        cartel_redis::Error::RequestTimeout(timeout)
                    )))) if timeout.phase() == cartel_redis::RequestPhase::Admission
                ));
                let mut acquire = pin!(Task::new(redis.connection()));
                let mut alarms = Vec::new();
                let result = runtime.drive(PollFn::new(|context| {
                    let timer = context.driver().driver_ref().timer();
                    while let Ok(alarm) = timer.try_alarm() {
                        alarms.push(alarm);
                    }
                    let poll = context.poll(acquire.as_mut());
                    if poll.is_ready() {
                        assert!(timer.try_alarm().is_ok(), "completed lease timer");
                    }
                    poll
                }));
                assert!(matches!(
                    result,
                    Ok(Err(cartel_redis::Error::RequestTimeout(timeout)))
                        if timeout.phase() == cartel_redis::RequestPhase::Lease
                ));
            },
        );
    reports.events().expect("valid reclaim observations");
}

#[test]
fn detached_blocks_lease() {
    let config = BASE
        .window(Positive::from_millis::<10>())
        .build()
        .expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(Duration::from_secs(1)))?;
            assert_ne!(socket.read(&mut [0; 128])?, 0);
            socket.wait_closed()
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |runtime| {
                        let redis = runtime.root_client();

                        assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                        assert!(
                            matches!(
                                runtime.drive(
                                    fibers::TEST.poll_once(redis.command::<(), _>(&[b"PING"]))
                                ),
                                Ok(None)
                            ),
                            "command completed before it could be detached"
                        );
                        assert!(matches!(
                            runtime.drive(redis.connection()),
                            Ok(Err(cartel_redis::Error::RequestTimeout(timeout)))
                                if timeout.phase() == cartel_redis::RequestPhase::Lease
                        ));
                    },
                );
            reports.events().expect("valid reclaim observations");
            server
                .finish()
                .expect("Redis lifecycle")
                .expect("Redis server");
        },
    )
    .expect("start Redis server");
}

#[test]
fn pool_timeout_reconnects() {
    let config = BASE
        .window(Positive::from_millis::<10>())
        .build()
        .expect("valid redis configuration");
    AcceptScript::with(|peer| peer.recover(), |server| {
        let reports = topology::Prepared::try_from((config, server.addr()))
            .expect("Redis topology")
            .run(
                |runtime| {
                    let redis = runtime.root_client();

                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(redis.command::<(), _>(&[b"PING"])),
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
                    let result = runtime.drive(PollFn::new(|context| {
                        let timer = context.driver().driver_ref().timer();
                        while let Ok(alarm) = timer.try_alarm() {
                            alarms.push(alarm);
                        }
                        let poll = context.poll(ping.as_mut());
                        if poll.is_ready() {
                            assert!(timer.try_alarm().is_ok(), "completed command timer");
                        }
                        poll
                    }));
                    assert!(
                        matches!(result, Ok(Ok(()))),
                        "replacement connection serves the command"
                    );
                },
            );
        reports.events().expect("valid reclaim observations");
        server
            .finish()
            .expect("Redis lifecycle")
            .expect("Redis server");
    })
    .expect("start Redis server");
}

#[test]
fn timeout_keeps_new_lease() {
    let config = BASE
        .window(Positive::from_millis::<100>())
        .build()
        .expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = peer.accept_in(Some(Duration::from_secs(1)))?;
            socket.read_wait(Some(GUARD))?;
            let mut request = [0; PING.len()];
            socket.read_exact(&mut request)?;
            assert_eq!(request, PING);
            socket.write_all(b"-ERR completed\r\n")?;
            socket.pong()
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |runtime| {
                        let redis = runtime.root_client();
                        assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                        let mut old = Box::pin(Task::new(redis.command::<(), _>(&[b"PING"])));
                        assert!(
                            runtime
                                .drive(fibers::TEST.poll_once(old.as_mut()))
                                .expect("submit pooled command")
                                .is_none()
                        );
                        let mut lease = fibers::TEST
                            .try_run(runtime, redis.connection())
                            .expect("drive replacement lease")
                            .ok()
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
                    },
                );
            reports.events().expect("valid reclaim observations");
            server
                .finish()
                .expect("Redis lifecycle")
                .expect("Redis server");
        },
    )
    .expect("start Redis server");
}

#[test]
fn lease_timeout_reconnects() {
    let config = BASE
        .window(Positive::from_millis::<10>())
        .build()
        .expect("valid redis configuration");
    AcceptScript::with(|peer| peer.recover(), |server| {
        let reports = topology::Prepared::try_from((config, server.addr()))
            .expect("Redis topology")
            .run(
                |runtime| {
                    let redis = runtime.root_client();

                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    let conn = runtime
                        .drive(redis.connection())
                        .expect("drive active connection");
                    let mut conn = conn.ok().expect("lease active connection");
                    assert!(matches!(
                        runtime.drive(conn.command::<(), _>(&[b"PING"])),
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
                    let next = runtime
                        .drive(redis.connection())
                        .expect("drive replacement lease");
                    let mut next = next.ok().expect("lease replacement generation");
                    assert!(matches!(
                        runtime.drive(conn.command::<(), _>(&[b"PING"])),
                        Ok(Err(reply::Failure::Control(
                            cartel_redis::Error::Unavailable
                        )))
                    ));
                    drop(conn);
                    assert!(
                        matches!(runtime.drive(next.command::<(), _>(&[b"PING"])), Ok(Ok(()))),
                        "dropping the retired lease preserves the replacement lease"
                    );
                },
            );
        reports.events().expect("valid reclaim observations");
        server
            .finish()
            .expect("Redis lifecycle")
            .expect("Redis server");
    })
    .expect("start Redis server");
}

#[test]
fn release_wakes_waiters() {
    let config = Builder::new(settings::Capacities {
        connections: 2,
        response_bytes: 256,
        response_frame_values: 1,
        ..CAPACITIES
    })
    .window(Positive::from_secs::<1>())
    .build()
    .expect("valid redis configuration");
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
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |runtime| {
                        let redis = runtime.root_client();

                        let first = runtime
                            .drive(redis.connection())
                            .expect("drive first connection");
                        let first = first.ok().expect("lease first connection");
                        let second = runtime
                            .drive(redis.connection())
                            .expect("drive second connection");
                        let second = second.ok().expect("lease second connection");
                        let joined = Join::new(
                            redis.command::<(), _>(&[b"PING"]),
                            redis.connection(),
                        );
                        let result = runtime.drive(Release::new(
                            joined,
                            (first, second),
                        ));
                        let (ping, lease) = result.expect("drive released waiters");
                        assert!(ping.is_ok(), "released request must complete");
                        assert!(lease.is_ok(), "released lease must wake its waiter");
                    },
                );
            reports.events().expect("valid reclaim observations");
            server
                .finish()
                .expect("Redis lifecycle")
                .expect("Redis server");
        },
    )
    .expect("start Redis server");
}

#[test]
fn idle_lease_remains() {
    let config = Builder::new(settings::Capacities {
        connections: 2,
        admission_waiters: 1,
        response_bytes: 256,
        response_frame_values: 1,
        ..CAPACITIES
    })
    .window(Positive::from_millis::<20>())
    .build()
    .expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let timeout = Some(Duration::from_secs(1));
            for socket in [peer.accept_in(timeout)?, peer.accept_in(timeout)?] {
                socket.read_wait(Some(Duration::from_millis(500)))?;
                match socket.read(&mut [0; 128]) {
                    Ok(0) | Err(peer::Error::TimedOut) => {}
                    Ok(_) => socket.wait_closed()?,
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        },
        |server| {
            let reports = topology::Prepared::try_from((config, server.addr()))
                .expect("Redis topology")
                .run(
                    |runtime| {
                        let redis = runtime.root_client();

                        let blocked = runtime
                            .drive(redis.connection())
                            .expect("drive blocked connection");
                        let mut blocked = blocked.ok().expect("lease blocked connection");
                        let idle = runtime
                            .drive(redis.connection())
                            .expect("drive idle connection");
                        let idle = idle.ok().expect("lease idle connection");
                        assert!(
                            matches!(
                                runtime.drive(
                                    fibers::TEST.poll_once(blocked.command::<(), _>(&[b"PING"]))
                                ),
                                Ok(None)
                            ),
                            "leased command completed before detachment"
                        );
                        drop(blocked);
                        drop(idle);
                        assert!(
                            matches!(runtime.drive(redis.connection()), Ok(Ok(_))),
                            "released connections must return to the pool"
                        );
                    },
                );
            reports.events().expect("valid reclaim observations");
            server
                .finish()
                .expect("Redis lifecycle")
                .expect("Redis server");
        },
    )
    .expect("start Redis server");
}
