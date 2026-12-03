use crate::common::external::Db;
use crate::common::external::runtime::Limits;
use crate::common::external::runtime::try_suffix;
use crate::common::port::Reply;
use cartel_pg::Identifier;
use common::env;
use std::env::var_os;
use std::num::NonZero;

use dope_test::fibers;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn listen_unlisten_api() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let suffix = try_suffix().expect("fixture suffix");
            let channel = ::std::format!("cartel_test_\"{suffix}");
            let guard =
                rt.drive(client.listen(
                    Identifier::try_from(&mut channel.clone()).expect("channel identifier"),
                ))?;
            let guard = guard.ok().expect("LISTEN succeeds");
            ::core::assert_eq!(guard.channel(), channel);
            assert!(rt.drive(guard.unlisten())?.is_ok(), "UNLISTEN succeeds");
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
fn listen_cancel() {
    Db::try_run(env::NAMES.map(var_os),Default::default(),|rt, client| {
            let channel = ::std::format!(
                "cartel_cancel_open_{}",
                try_suffix().expect("fixture suffix")
            );
            rt.drive(dope_fiber::fiber!('_ => async move {
                ::core::assert!(
                    fibers::TEST
                        .poll_once(client.listen(Identifier::try_from(&mut channel.clone()).expect("channel identifier")))
                        .await
                        .is_none()
                );
                let sql = ::std::format!("NOTIFY \"{}\"", channel.replace('"', "\"\""));
                ::core::assert!(client
                    .command(&sql)
                    .await
                    .is_ok(), "NOTIFY succeeds");
                ::core::assert!(
                    fibers::TEST
                        .poll_once(client.next())
                        .await
                        .is_none()
                );
            }))?;
            Ok(())
        },|reply| assert!(reply.is_ok(), "PostgreSQL reply: {:?}", reply.as_ref().err().map(Reply::from)),|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL fixture");
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn unlisten_cancel() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let channel = ::std::format!(
                "cartel_cancel_close_{}",
                try_suffix().expect("fixture suffix")
            );
            rt.drive(dope_fiber::fiber!('_ => async move {
                let guard = client
                    .listen(Identifier::try_from(&mut channel.clone()).expect("channel identifier"))
                    .await;
                let guard = guard.ok().expect("LISTEN succeeds");
                ::core::assert!(fibers::TEST.poll_once(guard.unlisten()).await.is_none());

                let sql = ::std::format!("NOTIFY \"{}\"", channel.replace('"', "\"\""));
                ::core::assert!(client
                    .command(&sql)
                    .await
                    .is_ok(), "NOTIFY succeeds");
                ::core::assert!(
                    fibers::TEST
                        .poll_once(client.next())
                        .await
                        .is_none()
                );
            }))?;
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
fn listen_notify_delivery() {
    Db::try_run(
        env::NAMES.map(var_os),
        Limits::new(NonZero::<usize>::MIN.saturating_add(1)),
        |rt, client| {
            let suffix = try_suffix().expect("fixture suffix");
            let channel = ::std::format!("cartel_notify_{suffix}");
            let payload = "hello world";
            rt.drive(dope_fiber::fiber!('_ => async move {
            let guard = client
                .listen(Identifier::try_from(&mut channel.clone()).expect("channel identifier"))
                .await;
            let guard = guard.ok().expect("LISTEN succeeds");
            let notifier = client;
            let escaped = payload.replace('\'', "''");
            let sql = ::std::format!("NOTIFY \"{}\", '{}'", channel.replace('"', "\"\""), escaped);
            ::core::assert!(notifier
                .command(&sql)
                .await
                .is_ok(), "NOTIFY succeeds");
            let n = guard.query().next().await;
            let n = n.ok().expect("notification arrives");
            ::core::assert_eq!(n.channel(), channel);
            ::core::assert_eq!(n.payload(), payload);
            ::core::assert!(n.pid() > 0);
            ::core::assert!(guard.unlisten().await.is_ok(), "UNLISTEN succeeds");
        }))?;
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
