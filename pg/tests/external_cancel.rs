use crate::common::external::user::{Lookup, Write};
use cartel_pg::api::tx::control::error::Kind;
use cartel_pg::api::{Client, results::owned::Convert as _};
use cartel_pg::{port, reply};
use common::external::observer::Pg;
use common::external::runtime::{self, Limits};
use common::wire::Counted;
use common::{env::Env, external::Db};
use dope::core::client::provider::{Bind as _, Setup as _};
use dope::core::executor::drive;
use dope::core::executor::task::Join;
use dope::core::executor::session::PROPAGATE;
use dope::manifold;
use dope::{
    core::client::Pair,
    core::driver::{route::Id, settings::claim::Needs},
    manifold::network::wire::{Identity, domain::Local},
    manifold::{app::env::Bundle, service, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::fibers;
use dope_test::{harness::{Executor, GUARD}, reclaim::Reports};
use std::{cell::Cell, num::NonZero, time::Duration};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn quarantines_transaction() -> Result<(), runtime::Error> {
    Limits::default().try_database::<Db>(|rt, client| {
        let mut tx = rt.drive((), client.begin())?.expect("tx begins");
        assert!(
            matches!(rt.drive((), Write::rename(&tx, 1, "outer".into()))?, Ok(())),
            "outer update succeeds"
        );
        {
            let point = rt.drive((), tx.savepoint("drop_me"))?.expect("save opens");
            assert!(
                matches!(
                    rt.drive((), Write::rename(&point, 1, "inner".into()))?,
                    Ok(())
                ),
                "inner update succeeds"
            );
        }
        drop(tx);
        ::core::assert_eq!(
            rt.drive((), Lookup::by_id(client, 1))?
                .try_own()
                .expect("successful typed query")
                .name,
            "alice"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn bounded_cancel_slots() {
    let (input, observer) = Env::try_fields::<true>().expect("PostgreSQL test configuration");
    let main_db = input.database();
    let other_db = observer.as_deref().unwrap_or(main_db);
    let address = input.address();
    let snapshot = || {
        service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        )
    };
    let main = port::Port::<Pg>::plan(
        input.try_database(main_db).expect("PostgreSQL config"),
        Limits::default().try_config().expect("PostgreSQL limits"),
    )
    .assemble::<Bundle<Tcp, Identity, Throughput>>(
        snapshot(),
        Duration::from_millis(500),
        Duration::from_secs(512),
    )
    .expect("main plan");
    let observer = port::Port::<port::Configured<Pg>, 1>::plan(
        input.try_database(other_db).expect("PostgreSQL config"),
        Limits::new(NonZero::<usize>::MIN.saturating_add(1))
            .try_config()
            .expect("PostgreSQL limits"),
    )
    .assemble::<Bundle<Tcp, Counted, Throughput>>(
        snapshot(),
        Duration::from_millis(500),
        Duration::from_secs(512),
    )
    .expect("observer plan");
    let layout = Needs::from_tree(&(&main, &observer))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("paired topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    let opens = Cell::new(0);
    Executor((), layout)
        .try_run(&mut reports, |stage, (db, watch): &mut (_, _), seed| {
            let (routes, route) = seed.split().1.split();
            let other = routes.split().1.rank::<1>();
            let (main, pending) = main
                .prepare(&mut (), stage.driver())
                .map_err(manifold::BuildError::Factory)?;
            let main = main
                .bind((pending, db, route.rank::<0>()), stage.driver())
                .map_err(manifold::BuildError::Create)?;
            let (observer, pending) = observer
                .open(stage.driver())
                .map_err(manifold::BuildError::Factory)?;
            let observer = pending
                .bind_wire(&observer, Local::new(&opens), (), stage.driver(), other, watch)
                .map_err(manifold::BuildError::Create)?;
            Ok::<_, manifold::BuildError<port::Build>>(PROPAGATE.run(
                stage,
                Pair::new(main, observer),
                GUARD,
                |runtime| {
                    let (client, observer) = runtime.root_client();
                    runtime
                        .drive((), client.wait_ready())?
                        .expect("PostgreSQL ready");
                    runtime
                        .drive((), observer.wait_ready())?
                        .expect("observer ready");
                    const SLEEP: &str = "SELECT pg_catalog.pg_sleep(30) AS cartel_cancel_fixture";
                    let wait = |pid, database| {
                        let waiting = dope_fiber::fiber!('_ => async move {
                            while !Pg::waits(observer, pid, database, other_db, SLEEP).await? {}
                            Ok::<(), reply::Error<'_, 1>>(())
                        });
                        dope_fiber::fiber!('_ => async move {
                            fibers::TEST.within(waiting).await
                                .expect("observer timer")
                                .expect("observer deadline")
                                .expect("observer query");
                        })
                    };
                    for reused in [false, true] {
                        let tx = runtime.drive((), client.begin())?.expect("tx begins");
                        let token = tx.cancel_token().expect("backend key data");
                        if reused {
                            assert!(
                                runtime
                                    .drive((), fibers::TEST.poll_once(token.cancel()))?
                                    .is_none(),
                                "cancel must first reserve and remain pending"
                            );
                        } else {
                            assert!(token.pid() != 0);
                        }
                        let query = Client::from(&tx).command(SLEEP);
                        let pid = token.pid();
                        let request = &token;
                        let waiting = wait(pid, main_db);
                        let cancel = dope_fiber::fiber!('_ => async move {
                            waiting.await;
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
                        });
                        let (query, ()) = runtime.drive((), Join::new(query, cancel))?;
                        cancelled(query);
                        runtime
                            .drive((), tx.rollback())?
                            .expect("native cancel rollback");
                    }
                    let tx = runtime
                        .drive((), observer.begin())?
                        .expect("observer transaction");
                    let pid = tx.backend_pid().expect("configured backend PID");
                    let waiting = wait(pid, other_db);
                    let cancel = dope_fiber::fiber!('_ => async move {
                        waiting.await;
                        Pg::cancel_backend(observer, pid).await
                    });
                    let query = Client::from(&tx).command(SLEEP);
                    let (query, signal) = runtime.drive((), Join::new(query, cancel))?;
                    assert!(signal.expect("signal result"));
                    cancelled(query);
                    runtime
                        .drive((), tx.rollback())?
                        .expect("authenticated cancel rollback");
                    Ok::<(), drive::Error>(())
                },
            ))
        })
        .expect("application entry")
        .expect("paired install")
        .expect("paired session")
        .expect("application driver");
    reports.assert_empty();
    assert!(opens.get() >= 2);
}

fn cancelled<const ID: u8>(query: Result<(), reply::Error<'_, ID>>) {
    assert!(query.is_err_and(
        |error| error.as_server().map(|error| error.primary().code.as_str()) == Some("57014")
    ));
}
