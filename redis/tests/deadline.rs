use crate::common::session::held;
use cartel_redis::value::reply;
use std::{net::SocketAddr, pin::pin, time::Duration};

use cartel_redis::client::settings::{self, Builder};
use common::{
    session::{
        CAPACITIES, config,
        deadline::*,
        held::{PING, first_request},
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
    let config = config(Positive::from_millis::<5>()).expect("valid redis configuration");
    let reports = topology::Prepared::try_from((config, SocketAddr::from(([127, 0, 0, 1], 0))))
        .expect("Redis topology")
        .run(
            |runtime| {
                let redis = runtime.root_client();

                assert!(matches!(
                    runtime.drive(redis.command::<(), _>(&[b"PING"])),
                    Ok(Err(cartel_redis::reply::Failure::Control(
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
                    Ok(Some(Err(cartel_redis::reply::Failure::Control(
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
            |native| {
                native
                    .expect("native runtime")
                    .expect("Redis build")
                    .expect("Redis session")
            },
        );
    reports.events().expect("valid reclaim observations");
}

#[test]
fn detached_blocks_lease() {
    let config = config(Positive::from_millis::<10>()).expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = accept_within(peer)?;
            socket.read_wait(Some(Duration::from_secs(1)))?;
            assert_ne!(socket.read(&mut [0; 128])?, 0);
            wait_closed(&socket)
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
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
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
    let config = config(Positive::from_millis::<10>()).expect("valid redis configuration");
    AcceptScript::with(recovery_server, |server| {
        let reports = topology::Prepared::try_from((config, server.addr()))
            .expect("Redis topology")
            .run(
                |runtime| {
                    let redis = runtime.root_client();

                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    assert!(matches!(
                        runtime.drive(redis.command::<(), _>(&[b"PING"])),
                        Ok(Err(cartel_redis::reply::Failure::Control(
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
                |native| {
                    native
                        .expect("native runtime")
                        .expect("Redis build")
                        .expect("Redis session")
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
    let config = config(Positive::from_millis::<100>()).expect("valid redis configuration");
    AcceptScript::with(
        |peer| {
            let socket = accept_within(peer)?;
            socket.read_wait(Some(GUARD))?;
            let mut request = [0; PING.len()];
            socket.read_exact(&mut request)?;
            assert_eq!(request, PING);
            socket.write_all(b"-ERR completed\r\n")?;
            held::pong_once(&socket)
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
                            Ok(Err(cartel_redis::reply::Failure::Control(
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
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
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
    let config = config(Positive::from_millis::<10>()).expect("valid redis configuration");
    AcceptScript::with(recovery_server, |server| {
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
                        Ok(Err(cartel_redis::reply::Failure::Control(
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
                        Ok(Err(cartel_redis::reply::Failure::Control(
                            cartel_redis::Error::Unavailable
                        )))
                    ));
                    drop(conn);
                    assert!(
                        matches!(runtime.drive(next.command::<(), _>(&[b"PING"])), Ok(Ok(()))),
                        "dropping the retired lease preserves the replacement lease"
                    );
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("Redis build")
                        .expect("Redis session")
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
            let sockets = [accept_within(peer)?, accept_within(peer)?];
            let mut sockets = sockets.each_ref();
            let first = first_request(&mut sockets, PING, &mut [0; PING.len()])?;
            sockets[first].write_all(b"+PONG\r\n")?;
            for socket in sockets {
                socket.read_wait(Some(Duration::from_millis(500)))?;
                wait_closed(socket)?;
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
                        let joined = Box::pin(Task::new(Join::new(
                            redis.command::<(), _>(&[b"PING"]),
                            redis.connection(),
                        )));
                        let release = release_after_poll(joined, (first, second));
                        let result = runtime.drive(release);
                        let (ping, lease) = result.expect("drive released waiters");
                        assert!(ping.is_ok(), "released request must complete");
                        assert!(lease.is_ok(), "released lease must wake its waiter");
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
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
            for socket in [accept_within(peer)?, accept_within(peer)?] {
                socket.read_wait(Some(Duration::from_millis(500)))?;
                match socket.read(&mut [0; 128]) {
                    Ok(0) | Err(peer::Error::TimedOut) => {}
                    Ok(_) => wait_closed(&socket)?,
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
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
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
