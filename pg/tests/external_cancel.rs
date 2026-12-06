use crate::common::external::{Db, runtime};
use crate::{common::external::user::Lookup, common::external::user::Write};
use cartel_pg::api::tx::control::error::Kind;
use cartel_pg::api::{
    Client,
    results::owned::{self, Convert as _},
};
use cartel_pg::port;
use common::env::Env;
use common::external::observer::Pg;
use common::external::runtime::Limits;
use dope::core::client::provider::{Bind as _, Setup as _};
use dope::core::executor::drive;
use dope::core::executor::task::Join;
use dope::core::executor::{Build as _, session::PROPAGATE};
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
use std::{num::NonZero, time::Duration};

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn quarantines_transaction() -> Result<(), runtime::Error> {
    Db::try_run(Default::default(), |rt, client| {
        let mut tx = rt.drive(client.begin())?.ok().expect("tx begins");
        assert!(
            matches!(rt.drive(Write::rename(&tx, 1, "outer".into()))?, Ok(())),
            "outer update succeeds"
        );
        {
            let name = cartel_pg::Identifier::try_from(&mut String::from("drop_me"))
                .expect("identifier storage must allocate");
            let point = rt.drive(tx.savepoint(name))?.ok().expect("save opens");
            assert!(
                matches!(rt.drive(Write::rename(&point, 1, "inner".into()))?, Ok(())),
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
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn bounded_cancel_slots() {
    let (input, observer) = Env::try_fields::<true>().expect("PostgreSQL test configuration");
    let main_db = input.database();
    let other_db = observer.as_deref().unwrap_or(main_db);
    let address = input.address();
    for reused in [false, true] {
        let settings = Limits::new(NonZero::<usize>::MIN)
            .try_config()
            .expect("PostgreSQL limits");
        let snapshot = || {
            service::Snapshot::from_one(
                service::Revision::new(1),
                service::Endpoint::new(address, address),
            )
        };
        let main = port::Port::<Pg>::plan(
            input.try_config().expect("PostgreSQL config"),
            settings.clone(),
        )
        .assemble::<Bundle<Tcp, Identity, Throughput>>(
            snapshot(),
            Duration::from_millis(500),
            Duration::from_secs(512),
        )
        .expect("main plan");
        let observer = port::Port::<Pg, 1>::plan(
            input.try_database(other_db).expect("PostgreSQL config"),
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
                let (main, pending) = main
                    .prepare(&mut (), stage.driver())
                    .map_err(manifold::BuildError::Factory)?;
                let main = main
                    .bind(pending, stage.driver())
                    .map_err(manifold::BuildError::Create)?;
                let (observer, pending) = observer
                    .prepare(&mut (), stage.driver())
                    .map_err(manifold::BuildError::Factory)?;
                let observer = observer
                    .bind(pending, stage.driver())
                    .map_err(manifold::BuildError::Create)?;
                Ok::<_, manifold::BuildError<port::Build>>(PROPAGATE.run_for(
                    stage,
                    Pair::new(main, observer),
                    GUARD,
                    |runtime| {
                        let (client, observer) = runtime.root_client();
                        runtime
                            .drive(client.wait_ready())?
                            .ok()
                            .expect("PostgreSQL ready");
                        let tx = runtime.drive(client.begin())?.ok().expect("tx begins");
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
                        let query = Client::from(&tx).command("SELECT pg_sleep(30)");
                        let pid = token.pid();
                        let request = &token;
                        let waiting = dope_fiber::fiber!('_ => async move {
                            observer.wait_ready().await?;
                            while !Pg::waits(observer, pid, main_db, other_db).await? {}
                            Ok::<(), owned::Error<'_, 1>>(())
                        });
                        let cancel = dope_fiber::fiber!('_ => async move {
                            let observed = fibers::TEST.within(waiting).await;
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
                            Err(owned::Error::Query(error)) => {
                                assert!(observed.is_ok(), "observer query: {:?}", error.kind());
                            }
                            Err(owned::Error::Decode(error)) => {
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
        reports.assert_empty();
    }
}
