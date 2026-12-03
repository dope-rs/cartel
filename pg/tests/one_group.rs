use cartel_pg::api::tx::Builder;
use crate::common::transaction;
use cartel_pg::api::traits::Stream as _;
use dope::manifold::network::listener::topology::Layout;
use dope::runtime::random::HashState;
use std::{num::NonZero, pin::pin, time::Duration};

use cartel_pg::{
    api::{
        results::group::{Outcome, Position, Sync},
        tx::FinishError,
    },
    port,
    port::config,
    reply,
};
use common::{
    port::{Queries, Reply},
    postgres::group::{self, COMMAND_ERROR},
    topology,
    wire::checked::{Database, TextQuery},
};
use dope::core::executor::task::Task;
use dope::{
    core::driver::route::Id,
    core::executor::session::Completion,
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::{
    fibers,
    harness::{GUARD, peer::TcpScript},
    reclaim::Reports,
};
use o3::base::time::Positive;

pub mod common;

#[test]
fn deadline_keeps_results() {
    TcpScript::with(group::settled, |server| {
        let config = Queries::try_groups(
            NonZero::new(3).expect("records"),
            NonZero::new(256).expect("bytes"),
        )
        .expect("bounded group config");
        let config =
            config::Config::with_window(config.capacities(), Positive::from_millis::<50>())
                .and_then(|timed| timed.with_groups(config.groups().expect("group limits")))
                .expect("bounded group deadline");
        let plan = port::Port::<Database>::plan(Queries::try_config().expect("credentials"), config);
        topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
            let client = runtime.root_client();
            runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
            let mut group = pin!(Task::new(client.run_group::<TextQuery, _, _, 3>([(); 3])));
            assert!(runtime.drive(fibers::TEST.poll_once(group.as_mut())).expect("admission driver").is_none());
            let marker = runtime.drive(client.next()).expect("notification driver").ok().expect("Sync marker");
            assert_eq!(marker.payload(), "settled");
            fibers::TEST.try_pause(runtime, Duration::from_millis(50)).expect("group deadline driver");
            let failure = runtime.drive(group.as_mut()).expect("group driver").err().expect("expired group");
            assert_eq!(failure.sync(), Sync::Complete);
            assert!(matches!(failure.outcomes(), [Outcome::Completed(row), Outcome::Server, Outcome::Skipped] if row.decode().expect("completed row").lease == 3));
            assert_eq!(failure.diagnostic(1).expect("command error").code().as_str(), "23505");
            assert!(matches!(failure.cause(), Some(reply::Error::Driver(cartel_pg::Error::RequestTimeout(elapsed))) if elapsed.phase() == cartel_pg::RequestPhase::Response));
        },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
        server
            .finish()
            .expect("group peer execution")
            .expect("group peer protocol");
    })
    .expect("group peer");
}

#[test]
fn rows_outlive_group() -> Result<(), String> {
    use common::postgres::startup;
    use dope::core::driver::{
        life::{creation::Attempt, domain},
        settings::claim,
    };
    use dope::core::executor::Build as _;
    use dope::core::executor::task::Join;
    use dope::{
        core::{
            driver::route::{KeyTag, table::conn::Capacity},
            io::socket,
        },
        manifold::{app::receive, network::listener, service},
    };
    use dope_fiber::net::server;

    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("peer listener");
    let addr = bound.local_addr();
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let node = port::Port::<Database>::plan(
        Queries::try_config().expect("credentials"),
        Queries::try_groups(
            NonZero::new(3).expect("records"),
            NonZero::new(256).expect("bytes"),
        )
        .expect("bounded group config"),
    )
    .assemble::<Bundle<Tcp, Identity, Throughput>>(
        snapshot,
        Duration::from_millis(1),
        Duration::from_secs(1),
    )
    .expect("group plan");
    let peer = server::Plan::<Identity, KeyTag<1>>::new(Capacity::fixed::<1>(), Identity);
    let layout = Layout::<KeyTag<1>, receive::Owned>::new(Capacity::fixed::<1>());
    let layout = claim::Needs::from_tree(&(&node, &layout))
        .and_then(|needs| needs.resolve::<Throughput>())
        .expect("topology");
    let mut reports = Reports::new(layout, [Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut report = Completion::new();
    let mut attempt = Attempt::new();
    let source = match ().try_build(&mut attempt, layout) {
        Ok(source) => source,
        Err(error) => return Err(format!("driver: {:?}", error.kind())),
    };
    let mut teardown = domain::Teardown::default();
    source
        .run(
            &mut teardown,
            (),
            (),
            |(), _, session| {
                let port::Node {
                    settings,
                    set,
                    plan,
                } = node;
                let (root, protocol, ingress) =
                    settings.prepare(session.driver()).expect("PostgreSQL port");
                let root = pin!(root);
                let root = root.as_ref().get_ref();
                let host = root
                    .try_bind::<Bundle<Tcp, Identity, Throughput>>(
                        protocol,
                        ingress,
                        plan,
                        set,
                        session.driver(),
                    )
                    .expect("PostgreSQL connector");
                let hash = HashState::new(session.driver(), listener::Domain::DEFAULT);
                let port = peer
                    .try_build(session.driver().storage())
                    .expect("peer storage");
                let watch = listener::Watch::new();
                let listener = server::Listener::<KeyTag<1>, Tcp, Identity, _>::adopt(
                    &port,
                    server::Config {
                        direct_flights: 0.into(),
                        bind: addr,
                        backlog: socket::Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    session.driver(),
                )
                .expect("install peer");
                let peer = listener.handle();
                session
                    .with_quiesce(
                        &mut report,
                        topology::App::new(host, listener),
                        GUARD,
                        |runtime| {
                            let client = runtime.client(topology::App::connector);
                            let mut io = fibers::TEST
                        .try_run(runtime, dope_fiber::fiber!('_ => async move {
                            let mut io = peer.accept().await.ok().expect("peer connection");
                            startup::request(&mut io, true).await;
                            assert!(io.write_all(startup::AUTHENTICATED).await.is_ok());
                            startup::request(&mut io, false).await;
                            assert!(io.write_all(group::CATALOG_READY).await.is_ok());
                            client.wait_ready().await.ok().expect("ready PostgreSQL");
                            io
                        }))
                        .expect("startup driver");
                            let mut stream = client.run_stream::<TextQuery, _, _>(());
                            let mut group =
                                pin!(Task::new(client.run_group::<TextQuery, _, _, 2>([(); 2])));
                            let (rows, mut io) = fibers::TEST
                        .try_run(runtime, dope_fiber::fiber!('_ => async move {
                            assert!(fibers::TEST.poll_once(stream.next()).await.is_none());
                            assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                            startup::request(&mut io, false).await;
                            assert!(io.write_all(transaction::DETACHED_RESPONSES[0]).await.is_ok());
                            drop(stream);
                            assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                            startup::request(&mut io, false).await;
                            assert!(io.write_all(group::ROWS_COMPLETED).await.is_ok());
                            let marker = client.next().await.ok().expect("completion marker");
                            assert_eq!(marker.channel(), "group");
                            assert!(fibers::TEST.poll_once(group.as_mut()).await.is_none());
                            assert!(io.write_all(startup::IDLE).await.is_ok());
                            let rows = group.as_mut().await.ok().expect("completed group");
                            (rows, io)
                        }))
                        .expect("group driver");
                            let peer = &mut io;
                            let exchange = dope_fiber::fiber!('_ => async move {
                                startup::request(peer, false).await;
                                assert!(peer.write_all(group::NEXT_ROW).await.is_ok());
                            });
                            let (next, ()) = fibers::TEST
                                .try_run(
                                    runtime,
                                    Join::new(
                                        client.run_group::<TextQuery, _, _, 1>([()]),
                                        exchange,
                                    ),
                                )
                                .expect("next group driver");
                            let next = next.ok().expect("active group owner released");
                            assert_eq!(rows[0].decode().expect("retained first").name, "first");
                            assert_eq!(rows[1].decode().expect("retained second").lease, 7);
                            assert_eq!(next[0].decode().expect("next row").lease, 11);
                        },
                    )
                    .expect("application session");
            },
            &mut reports,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("executor completion");
    assert!(reports.events().expect("native reclamation").is_empty());
    Ok(())
}

#[test]
fn errors_survive_finish() {
    TcpScript::with(group::transaction, |server| {
        let plan = port::Port::<Database>::plan(
            Queries::try_config().expect("credentials"),
            Queries::try_groups(
                NonZero::new(3).expect("records"),
                NonZero::new(256).expect("bytes"),
            )
            .expect("bounded group config"),
        );
        topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
            let client = runtime.root_client();
            runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
            let tx = runtime.drive(Builder::new(client).begin()).expect("begin driver").ok().expect("transaction");
            let outcome = runtime.drive(tx.query().run_group::<TextQuery, _, _, 3>([(); 3])).expect("group driver");
            let result = runtime.drive(tx.finish(outcome)).expect("finish driver");
            let error = result.err().expect("group failure");
            let failure = match error {
                FinishError::Operation(failure) => Ok(failure),
                FinishError::Commit(error) | FinishError::Rollback { rollback: error, .. } => Err(error),
            };
            let failure = failure
                .map_err(|error| format!("{:?}", Reply::from(&error)))
                .expect("rolled back group failure");
            assert_eq!(failure.sync(), Sync::Complete);
            assert!(matches!(failure.outcomes(), [Outcome::Completed(row), Outcome::Server, Outcome::Skipped] if row.decode().expect("retained row").name == "retained"));
            let details: Vec<_> = failure.diagnostics().iter().map(|entry| (entry.position, entry.fields.code().as_str(), entry.fields.message())).collect();
            assert_eq!(details, [(Position::Command(1), "23505", "duplicate"), (Position::Recovery, "XX000", "recovery")]);
        },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
        server
            .finish()
            .expect("group peer execution")
            .expect("group peer protocol");
    })
    .expect("group peer");
}

#[test]
fn sync_keeps_commands() {
    TcpScript::with(group::late_error, |server| {
        let plan = port::Port::<Database>::plan(
            Queries::try_config().expect("credentials"),
            Queries::try_groups(
                NonZero::new(3).expect("records"),
                NonZero::new(256).expect("bytes"),
            )
            .expect("bounded group config"),
        );
        topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
            let client = runtime.root_client();
            runtime.drive(client.wait_ready()).expect("ready driver").ok().expect("ready PostgreSQL");
            let failure = runtime.drive(client.run_group::<TextQuery, _, _, 2>([(); 2])).expect("group driver").err().expect("late Sync failure");
            assert_eq!(failure.sync(), Sync::Complete);
            assert!(matches!(failure.outcomes(), [Outcome::Completed(first), Outcome::Completed(second)] if first.decode().expect("first row").lease == 3 && second.decode().expect("second row").lease == 7));
            let detail = failure.diagnostics().iter().next().expect("Sync diagnostic");
            assert_eq!((detail.position, detail.fields.code().as_str()), (Position::Sync, "23505"));
        },|native| native.expect("native runtime").expect("PostgreSQL installation").expect("PostgreSQL session")).expect("PostgreSQL topology");
        server
            .finish()
            .expect("group peer execution")
            .expect("group peer protocol");
    })
    .expect("group peer");
}

#[test]
fn classify_error_scope() {
    for (detail, ready, position) in group::SCOPES {
        TcpScript::with(
            |socket| group::classified(socket, detail, ready),
            |server| {
                let plan = port::Port::<Database>::plan(
                    Queries::try_config().expect("credentials"),
                    Queries::try_groups(
                        NonZero::new(3).expect("records"),
                        NonZero::new(256).expect("bytes"),
                    )
                    .expect("bounded group config"),
                );
                topology::try_run(
                    plan,
                    server.addr(),
                    (1, 1_000),
                    Throughput,
                    |runtime| {
                        let client = runtime.root_client();
                        runtime
                            .drive(client.wait_ready())
                            .expect("ready driver")
                            .ok()
                            .expect("ready PostgreSQL");
                        let failure = runtime
                            .drive(client.run_group::<TextQuery, _, _, 2>([(); 2]))
                            .expect("group driver")
                            .err()
                            .expect("server failure");
                        let detail = failure
                            .diagnostics()
                            .iter()
                            .next()
                            .expect("retained diagnostic");
                        assert_eq!(detail.position, position);
                        if ready {
                            assert_eq!(failure.sync(), Sync::Complete);
                            assert!(matches!(
                                failure.outcomes(),
                                [Outcome::Server, Outcome::Skipped]
                            ));
                        } else {
                            assert_eq!(failure.sync(), Sync::Unobserved);
                            assert!(matches!(
                                failure.outcomes(),
                                [Outcome::Interrupted(_), Outcome::Interrupted(_)]
                            ));
                            assert!(failure.sync_error().is_some());
                        }
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("PostgreSQL installation")
                            .expect("PostgreSQL session")
                    },
                )
                .expect("PostgreSQL topology");
                server
                    .finish()
                    .expect("group peer execution")
                    .expect("group peer protocol");
            },
        )
        .expect("group peer");
    }
}

#[test]
fn capacity_keeps_error() {
    for records in [true, false] {
        TcpScript::with(group::overflow, |server| {
            let (count, bytes) = if records {
                (1, 256)
            } else {
                (3, COMMAND_ERROR.len())
            };
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("credentials"),
                Queries::try_groups(
                    NonZero::new(count).expect("records"),
                    NonZero::new(bytes).expect("bytes"),
                )
                .expect("bounded group config"),
            );
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |runtime| {
                    let client = runtime.root_client();
                    runtime
                        .drive(client.wait_ready())
                        .expect("ready driver")
                        .ok()
                        .expect("ready PostgreSQL");
                    let failure = runtime
                        .drive(client.run_group::<TextQuery, _, _, 2>([(); 2]))
                        .expect("group driver")
                        .err()
                        .expect("diagnostic capacity failure");
                    assert_eq!(failure.diagnostics().len(), 1);
                    let first = failure.diagnostic(0).expect("first diagnostic");
                    assert_eq!(
                        (first.code().as_str(), first.message()),
                        ("23505", "duplicate")
                    );
                    assert_eq!(failure.sync(), Sync::Unobserved);
                    assert!(matches!(
                        failure.outcomes(),
                        [Outcome::Server, Outcome::Interrupted(_)]
                    ));
                    assert!(match failure.sync_error() {
                        Some(reply::Error::Driver(cartel_pg::Error::GroupDiagnosticRecords {
                            capacity,
                        })) if records => capacity.get() == 1,
                        Some(reply::Error::Driver(cartel_pg::Error::GroupDiagnosticBytes(_)))
                            if !records =>
                            true,
                        _ => false,
                    });
                },
                |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                },
            )
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("group peer execution")
                .expect("group peer protocol");
        })
        .expect("group peer");
    }
}
