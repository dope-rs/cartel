use crate::common::external::Db;
use crate::common::port::Reply;
use crate::{
    common::external::own::Convert as _, common::external::user::Lookup,
    common::external::user::Write,
};
use cartel_pg::api::tx::Builder;
use cartel_pg::api::tx::control::error::Kind;
use cartel_pg::port;
use common::env::{self, Env};
use common::external::runtime::Limits;
use common::external::{Observer, own};
use dope::core::executor::drive;
use dope::core::executor::task::Join;
use dope::core::executor::{Build as _, session::Session};
use dope::manifold;
use dope::{
    core::client::Pair,
    core::driver::{route::Id, settings::claim::Needs},
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, service, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::fibers;
use dope_test::{harness::GUARD, reclaim::Reports};
use std::pin::pin;
use std::{env::var_os, num::NonZero, time::Duration};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn quarantines_transaction() {
    Db::try_run(
        env::NAMES.map(var_os),
        Default::default(),
        |rt, client| {
            let mut tx = rt
                .drive(Builder::new(client).begin())?
                .ok()
                .expect("tx begins");
            assert!(
                matches!(
                    rt.drive(Write::rename(tx.query(), 1, "outer".into()))?,
                    Ok(())
                ),
                "outer update succeeds"
            );
            {
                let name = cartel_pg::Identifier::try_from(&mut String::from("drop_me"))
                    .expect("identifier storage must allocate");
                let point = rt.drive(tx.savepoint(name))?.ok().expect("save opens");
                assert!(
                    matches!(
                        rt.drive(Write::rename(point.query(), 1, "inner".into()))?,
                        Ok(())
                    ),
                    "inner update succeeds"
                );
            }
            drop(tx);
            ::core::assert_eq!(
                rt.drive(Lookup::by_id(client, 1))?
                    .try_own()
                    .ok()
                    .expect("successful typed query")
                    .name,
                "alice"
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
fn bounded_cancel_slots() {
    let mut inputs = env::NAMES.map(var_os);
    let input = Env::try_load(inputs.clone()).expect("main PostgreSQL environment");
    if let Some(database) = var_os("PG_OBSERVER_DATABASE") {
        inputs[5] = Some(database);
    }
    let monitor = Env::try_load(inputs).expect("observer PostgreSQL environment");
    for reused in [false, true] {
        let address = input.address();
        let settings = Limits::new(NonZero::<usize>::MIN)
            .try_config()
            .expect("PostgreSQL limits");
        let snapshot = || {
            service::Snapshot::from_one(
                service::Revision::new(1),
                service::Endpoint::new(address, address),
            )
        };
        let main = port::Port::<Observer>::plan(
            input.try_config().expect("PostgreSQL config"),
            settings.clone(),
        )
        .assemble::<Bundle<Tcp, Identity, Throughput>>(
            snapshot(),
            Duration::from_millis(500),
            Duration::from_secs(512),
        )
        .expect("main plan");
        let observer = port::Port::<Observer, 1>::plan(
            monitor.try_config().expect("PostgreSQL config"),
            settings,
        )
        .assemble::<Bundle<Tcp, Identity, Throughput>>(
            snapshot(),
            Duration::from_millis(500),
            Duration::from_secs(512),
        )
        .expect("observer plan");
        let layout = Needs::from_tree(&(&main, &observer))
            .and_then(|needs| needs.resolve::<Throughput>())
            .expect("paired topology");
        let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
        ().run(
            layout,
            (),
            (),
            &mut reports,
            |(), _, stage| {
                let port::Node {
                    settings,
                    set,
                    plan,
                } = main;
                let (main, logic, ingress) = settings
                    .prepare(stage.driver())
                    .map_err(manifold::BuildError::Factory)?;
                let main = pin!(main);
                let main = main
                    .as_ref()
                    .get_ref()
                    .try_bind::<Bundle<Tcp, Identity, Throughput>>(
                        logic,
                        ingress,
                        plan,
                        set,
                        stage.driver(),
                    )
                    .map_err(manifold::BuildError::Create)?;
                let port::Node {
                    settings,
                    set,
                    plan,
                } = observer;
                let (observer, logic, ingress) = settings
                    .prepare(stage.driver())
                    .map_err(manifold::BuildError::Factory)?;
                let observer = pin!(observer);
                let observer = observer
                    .as_ref()
                    .get_ref()
                    .try_bind::<Bundle<Tcp, Identity, Throughput>>(
                        logic,
                        ingress,
                        plan,
                        set,
                        stage.driver(),
                    )
                    .map_err(manifold::BuildError::Create)?;
                Ok::<_, manifold::BuildError<port::Build>>(Session::run_for(
                    stage,
                    Pair::new(main, observer),
                    GUARD,
                    |runtime| {
                        let (client, observer) = runtime.root_client();
                        runtime
                            .drive(client.wait_ready())?
                            .ok()
                            .expect("PostgreSQL ready");
                        let tx = runtime
                            .drive(Builder::new(client).begin())?
                            .ok()
                            .expect("tx begins");
                        let token = tx.cancel_token().expect("backend key data");
                        if reused {
                            assert!(
                                runtime
                                    .drive(fibers::TEST.poll_once(token.cancel()))?
                                    .is_none(),
                                "cancel must first reserve and remain pending"
                            );
                        } else {
                            assert!(token.pid() != 0);
                        }
                        let query = tx.query().command("SELECT pg_sleep(30)");
                        let pid = token.pid();
                        let request = &token;
                        let (main_db, other_db) = (input.database(), monitor.database());
                        let cancel = dope_fiber::fiber!('_ => async move {
                            let observed = Observer::observe(
                                observer, pid, main_db, other_db,
                            ).await;
                            if reused {
                                assert!(
                                    matches!(request.cancel().await, Ok(())),
                                    "the released bounded cancel slot must be reusable"
                                );
                            } else {
                                let (first, second) = Join::new(
                                    request.cancel(), request.cancel(),
                                ).await;
                                assert!(matches!(first, Ok(())), "cancel request delivery");
                                assert!(
                                    second.as_ref().is_err_and(|error| matches!(
                                        error.kind(), Kind::Capacity { target, slots }
                                            if target == request.target() && slots.get() == 1
                                    )),
                                    "the first cancellation retains the only buffer"
                                );
                            }
                            observed
                        });
                        let (query, observed) = runtime.drive(Join::new(query, cancel))?;
                        let rollback = runtime.drive(tx.rollback())?;
                        let observed = observed
                            .expect("observer timer")
                            .expect("observer deadline");
                        match &observed {
                            Ok(()) => {}
                            Err(own::Error::Query(error)) => {
                                assert!(observed.is_ok(), "observer query: {:?}", error.kind());
                            }
                            Err(own::Error::Decode(error)) => {
                                assert!(observed.is_ok(), "observer row: {error:?}");
                            }
                        }
                        assert!(
                            query.as_ref().is_err_and(|error| error
                                .as_server()
                                .map(|error| error.fields().code().as_str())
                                == Some("57014")),
                            "query must be cancelled"
                        );
                        assert!(matches!(rollback, Ok(())), "tx rolls back");
                        Ok::<(), drive::Error>(())
                    },
                ))
            },
            |native| native.expect("application entry"),
        )
        .expect("paired install")
        .expect("paired session")
        .expect("application driver");
        assert!(reports.events().expect("native reclamation").is_empty());
    }
}
