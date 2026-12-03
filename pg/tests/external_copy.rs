use crate::common::external::Db;
use crate::common::external::runtime::Limits;
use crate::common::port::Reply;
use crate::common::postgres::accept;
use cartel_pg::api::traits::{Sink as _, Stream as _};
use common::env;
use dope::core::executor::task::PollFn;
use dope_test::harness::peer;
use std::array;
use std::env::var_os;
use std::{num::NonZero, task::Poll, thread, time::Duration};

use crate::common::{port::Queries, postgres::accept::Listener as _};
use cartel_pg::reply;
use o3::base::time::Positive;

use crate::common::external::{own, own::Convert as _, row::Copy, user::Lookup};

pub mod common;

#[test]
fn copy_out_done_ends_data() {
    for extra in [None, Some(b'c'), Some(b'd')] {
        peer::AcceptScript::with(
            move |listener| accept::copy_out_done(listener, extra),
            |server| {
                Limits::new(NonZero::<usize>::MIN)
                    .try_run::<Queries>(
                        server.addr(),
                        Queries::try_config().expect("database config"),
                        "public".to_owned(),
                        false,
                        |rt, client| {
                            let mut copy = client.copy_out("COPY items TO STDOUT");
                            let next = rt.drive(copy.next())?;
                            match extra {
                                None => assert!(matches!(next, Ok(None))),
                                Some(tag) => assert!(matches!(
                                    next,
                                    Err(reply::Error::Driver(
                                        cartel_pg::Error::UnexpectedReadyMessage(actual)
                                    )) if actual == tag
                                )),
                            }
                            Ok(())
                        },
                        |reply| {
                            assert!(
                                reply.is_ok(),
                                "PostgreSQL reply: {:?}",
                                reply.as_ref().err().map(Reply::from)
                            )
                        },
                        |native| {
                            native
                                .expect("native runtime")
                                .expect("PostgreSQL installation")
                                .expect("PostgreSQL session")
                        },
                    )
                    .expect("PostgreSQL runtime");
                server.finish().expect("COPY peer").expect("COPY protocol");
            },
        )
        .expect("COPY listener");
    }
}

#[test]
fn finish_at_capacity() {
    peer::AcceptScript::with(accept::copy_finish, |server| {
        Limits::new(NonZero::<usize>::MIN)
            .try_run::<Queries>(
                server.addr(),
                Queries::try_config().expect("database config"),
                "public".to_owned(),
                false,
                |rt, client| {
                    assert!(rt.drive(client.wait_ready())?.is_ok());
                    let timer = rt.drive(PollFn::new(|context| {
                        Poll::Ready(context.driver().driver_ref().timer())
                    }))?;
                    let mut alarms = Vec::new();
                    while let Ok(alarm) = timer.try_alarm() {
                        alarms.push(alarm);
                    }
                    drop(alarms.pop().expect("last available timer"));
                    let acquired = rt.drive(client.acquire())?.ok().expect("request frame");
                    let mut copy = acquired.copy_stream("COPY items FROM STDIN");
                    {
                        assert!(rt.drive(copy.write(&[]))?.is_ok());
                        let _alarm = timer.try_alarm().expect("completed COPY write timer");
                    }
                    drop(alarms);
                    let notice = rt
                        .drive(client.next())?
                        .ok()
                        .expect("COPY admission marker");
                    assert_eq!((notice.channel(), notice.payload()), ("copy", "ready"));
                    drop(notice);
                    let held = array::from_fn::<_, 16, _>(|_| client.command("SELECT 1"));
                    assert!(matches!(
                        rt.drive(client.command("SELECT 1"))?,
                        Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity))
                    ));
                    {
                        let finish = copy.finish();
                        let mut alarms = Vec::new();
                        while let Ok(alarm) = timer.try_alarm() {
                            alarms.push(alarm);
                        }
                        assert!(rt.drive(finish)?.is_ok());
                        let _alarm = timer.try_alarm().expect("completed COPY finish timer");
                    }
                    let [reuse, held @ ..] = held;
                    assert!(rt.drive(reuse)?.is_ok());
                    drop(held);
                    Ok(())
                },
                |reply| {
                    assert!(
                        reply.is_ok(),
                        "PostgreSQL reply: {:?}",
                        reply.as_ref().err().map(Reply::from)
                    )
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL runtime");
        server.finish().expect("COPY peer").expect("COPY protocol");
    })
    .expect("COPY listener");
}

#[test]
fn copy_cancel_reconnect() {
    peer::AcceptScript::with(
        |listener| listener.copy_recover(),
        |server| {
            Limits::new(NonZero::<usize>::MIN)
                .try_run::<Queries>(
                    server.addr(),
                    Queries::try_config().expect("database config"),
                    "public".to_owned(),
                    false,
                    |rt, client| {
                        assert!(rt.drive(client.wait_ready())?.is_ok());
                        for finish in [Some(false), Some(true), None] {
                            let mut copy = client.copy_stream("COPY missing FROM STDIN");
                            assert!(rt.drive(copy.write(&[]))?.is_ok(), "initial COPY admission");
                            let marker = rt
                                .drive(client.next())?
                                .ok()
                                .expect("server rejection marker");
                            assert_eq!(marker.channel(), "copy");
                            if let Some(finish) = finish {
                                let rejected = if finish {
                                    rt.drive(copy.finish())?
                                } else {
                                    rt.drive(copy.write(&[]))?
                                };
                                let error = rejected.err().expect("COPY rejection");
                                assert_eq!(
                                    error
                                        .as_server()
                                        .expect("server error")
                                        .fields()
                                        .code()
                                        .as_str(),
                                    "42P01",
                                );
                            } else {
                                copy.cancel();
                            }
                            assert!(
                                rt.drive(client.command("SELECT 1"))?.is_ok(),
                                "the replacement connection accepts a new command",
                            );
                        }
                        Ok(())
                    },
                    |reply| {
                        assert!(
                            reply.is_ok(),
                            "PostgreSQL reply: {:?}",
                            reply.as_ref().err().map(Reply::from)
                        )
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("PostgreSQL installation")
                            .expect("PostgreSQL session")
                    },
                )
                .expect("PostgreSQL runtime");
            server
                .finish()
                .expect("COPY peer")
                .expect("COPY recovery peer");
        },
    )
    .expect("COPY listener");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn copy_in_binary() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                client
                    .command("DELETE FROM cartel_pg_copy")
                    .await
                    .try_own()?;

                let mut buf = Vec::new();
                buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
                buf.extend_from_slice(&0i32.to_be_bytes());
                buf.extend_from_slice(&0i32.to_be_bytes());
                for (id, label) in [(1i64, "alpha"), (2, "beta"), (3, "gamma")] {
                    buf.extend_from_slice(&2i16.to_be_bytes());
                    buf.extend_from_slice(&8i32.to_be_bytes());
                    buf.extend_from_slice(&id.to_be_bytes());
                    buf.extend_from_slice(&(label.len() as i32).to_be_bytes());
                    buf.extend_from_slice(label.as_bytes());
                }
                buf.extend_from_slice(&(-1i16).to_be_bytes());

                client
                    .copy_in("COPY cartel_pg_copy (id, label) FROM STDIN BINARY", &buf)
                    .await
                    .map_err(own::Error::Query)?;

                let n = Copy::count_all(client)
                    .await
                    .try_own()?;
                ::core::assert_eq!(n, 3);
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "binary COPY IN must preserve rows");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn copy_out_deadline() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits {
            window: Some(Positive::from_millis::<100>()),
            ..Limits::default()
        },
        |rt, client| {
            let mut stream = client.copy_out("COPY cartel_pg_users TO STDOUT BINARY");
            let first = rt.drive(stream.next())?;
            ::core::assert!(matches!(first, Ok(Some(_))), "first chunk must arrive");
            thread::sleep(Duration::from_millis(150));
            let failure = rt.drive(stream.next())?;
            ::core::assert!(
                failure.as_ref().is_err_and(|error| ::core::matches!(
                    error,
                    reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))
                        if timeout.phase() == cartel_pg::RequestPhase::Response
                )),
                "COPY OUT deadline must not rearm per chunk"
            );
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn copy_in_deadline() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits {
            window: Some(Positive::from_millis::<100>()),
            ..Limits::default()
        },
        |rt, client| {
            let mut copy = client.copy_stream("COPY cartel_pg_copy (id, label) FROM STDIN BINARY");
            let mut header = Vec::new();
            header.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
            header.extend_from_slice(&0i32.to_be_bytes());
            header.extend_from_slice(&0i32.to_be_bytes());
            assert!(rt.drive(copy.write(&header))?.is_ok(), "COPY IN header");
            thread::sleep(Duration::from_millis(150));
            let failure = rt.drive(copy.finish())?;
            ::core::assert!(failure.as_ref().is_err_and(|error| ::core::matches!(
                error,
                reply::Error::Driver(cartel_pg::Error::RequestTimeout(timeout))
                    if timeout.phase() == cartel_pg::RequestPhase::Response
            )));
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn stream_chunks_at_limit() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits {
            inflight: Some(NonZero::<usize>::MIN),
            ..Limits::default()
        },
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                client
                    .command("DELETE FROM cartel_pg_copy")
                    .await
                    .map_err(own::Error::Query)?;
                let mut guard = client
                    .copy_stream("COPY cartel_pg_copy (id, label) FROM STDIN BINARY");
                let mut header = Vec::new();
                header.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
                header.extend_from_slice(&0i32.to_be_bytes());
                header.extend_from_slice(&0i32.to_be_bytes());
                guard.write(&header).await.map_err(own::Error::Query)?;
                for (id, label) in [(50i64, "p"), (51, "q")] {
                    let mut row = Vec::new();
                    row.extend_from_slice(&2i16.to_be_bytes());
                    row.extend_from_slice(&8i32.to_be_bytes());
                    row.extend_from_slice(&id.to_be_bytes());
                    row.extend_from_slice(&(label.len() as i32).to_be_bytes());
                    row.extend_from_slice(label.as_bytes());
                    guard.write(&row).await.map_err(own::Error::Query)?;
                }
                let mut trailer = Vec::new();
                trailer.extend_from_slice(&(-1i16).to_be_bytes());
                guard.write(&trailer).await.map_err(own::Error::Query)?;
                guard.finish().await.map_err(own::Error::Query)?;
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "streamed COPY IN must complete");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn cancel_reconnects() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits {
            inflight: Some(NonZero::<usize>::MIN),
            ..Limits::default()
        },
        |rt, client| {
            let result = rt.drive(dope_fiber::fiber!('_ => async move {
                client
                    .copy_stream("COPY cartel_pg_copy (id, label) FROM STDIN BINARY")
                    .cancel();
                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "alice"
                );

                let mut guard = client
                    .copy_stream("COPY cartel_pg_copy (id, label) FROM STDIN BINARY");
                let mut header = Vec::new();
                header.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
                header.extend_from_slice(&0i32.to_be_bytes());
                header.extend_from_slice(&0i32.to_be_bytes());
                guard.write(&header).await.map_err(own::Error::Query)?;
                guard.cancel();

                ::core::assert_eq!(
                    Lookup::by_id(client, 1)
                        .await
                        .try_own()?
                        .name,
                    "alice"
                );
                Ok::<(), own::Error<'_>>(())
            }))?;
            assert!(result.is_ok(), "cancelled COPY must release the connection");
            Ok(())
        },
        |reply| {
            assert!(
                reply.is_ok(),
                "PostgreSQL reply: {:?}",
                reply.as_ref().err().map(Reply::from)
            )
        },
        |native| {
            native
                .expect("native runtime")
                .expect("PostgreSQL installation")
                .expect("PostgreSQL session")
        },
    )
    .expect("PostgreSQL fixture");
}
