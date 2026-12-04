use cartel_pg::api::results::Row;
use cartel_pg::api::traits::{Sink as _, Stream as _};
use cartel_pg::api::tx::Builder;
use cartel_pg::{api, port, port::config, protocol::encode, reply};
use common::wire::checked::{Database, TextQuery};
use common::{port::*, topology};
use dope::core::executor::task::{PollFn, Task, context::PollResult};
use dope::core::executor::{Build as _, session::Session};
use dope::manifold;
use dope::{
    core::driver::route::Id, core::driver::schedule::clock::timer::Exhausted,
    manifold::app::env::Bundle, manifold::network::wire::Identity, manifold::timing::Throughput,
    net::tcp::Tcp,
};
use dope_test::{
    harness::{GUARD, peer::TcpScript},
    reclaim::Reports,
};
use std::mem::MaybeUninit;
use std::{net::SocketAddr, pin::pin, task::Poll, time::Duration};

type Env = Bundle<Tcp, Identity, Throughput>;

pub mod common;

#[test]
fn timer_capacity_is_exact() {
    let capacity = config::Capacities {
        connections: 1,
        inflight: 1,
        admission_waiters: 1,
        requests: config::Request {
            frames: 1,
            frame_bytes: 128,
        },
        responses: config::Response {
            items: 1,
            bytes: 128,
            frame_bytes: 128,
        },
        notifications: config::Notification {
            items: 1,
            bytes: 128,
        },
    };
    let config: config::Config = config::Config::new(capacity).expect("valid pg configuration");
    let ((), events) = {
        let prepared = topology::try_new::<_, Env>(
            port::Port::<Database>::plan(Queries::try_config().expect("database config"), config),
            SocketAddr::from(([127, 0, 0, 1], 0)),
            Duration::from_millis(1),
            Duration::from_millis(1_024),
        )
        .expect("topology fixture completed");
        let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
        let scoped = ().run(
            prepared.0,
            (),
            (),
            &mut reports,
            |(), _, stage| {
                let node = prepared.1;
                {
                    let port::Node {
                        settings,
                        set,
                        plan,
                    } = node;
                    let (port, logic, ingress) = settings
                        .prepare(stage.driver())
                        .map_err(manifold::BuildError::Factory)?;
                    let port = pin!(port);
                    let port = port.as_ref().get_ref();
                    let host = port
                        .try_bind::<Env>(logic, ingress, plan, set, stage.driver())
                        .map_err(manifold::BuildError::Create)?;
                    Ok::<_, manifold::BuildError<port::Build>>({
                        let timer = stage.driver().driver_ref().timer();
                        Session::run_for(stage, host, GUARD, |runtime| {
                            let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                            let mut alarms = Vec::new();
                            let failure = loop {
                                match timer.try_alarm() {
                                    Ok(alarm) => alarms.push(alarm),
                                    Err(error) => break error,
                                }
                            };
                            assert!(matches!(failure, Exhausted::Slots));
                            let bad_sql = "COPY\0";
                            let invalid = runtime
                                .drive(client.command(bad_sql))
                                .expect("invalid query driver");
                            let pending = client.command("SELECT 1");
                            let begin = Builder::new(client).begin();
                            assert!(matches!(
                                runtime.drive(client.command("SELECT 1")),
                                Ok(Err(reply::Error::Driver(cartel_pg::Error::Deadline(
                                    Exhausted::Slots
                                ))))
                            ));
                            let begin = runtime.drive(begin).expect("begin driver");
                            drop(pending);
                            drop(alarms.pop().expect("last timer"));
                            let mut input = client.copy_stream(bad_sql);
                            let mut output = client.copy_out(bad_sql);
                            let write = input.write(b"x");
                            let read = output.next();
                            let finish = client.copy_stream(bad_sql).finish();
                            alarms
                                .push(timer.try_alarm().expect("rejected COPY leaves timer free"));
                            drop((write, read));
                            for rejected in [
                                invalid,
                                runtime.drive(input.write(b"x")).expect("write driver"),
                                runtime.drive(output.next()).expect("read driver").map(drop),
                                runtime.drive(finish).expect("finish driver"),
                            ] {
                                assert!(matches!(
                                    rejected,
                                    Err(reply::Error::Driver(cartel_pg::Error::Request(
                                        encode::Error::StatementSqlNul { position: 4 }
                                    )))
                                ));
                            }
                            assert!(matches!(runtime.drive(output.next()), Ok(Ok(None))));
                            assert!(matches!(
                                runtime.drive(input.write(b"x")),
                                Ok(Err(reply::Error::Driver(cartel_pg::Error::Deadline(
                                    Exhausted::Slots
                                ))))
                            ));
                            assert!(matches!(
                                begin,
                                Err(reply::Error::Driver(cartel_pg::Error::Deadline(
                                    Exhausted::Slots
                                )))
                            ));
                            drop(alarms.pop().expect("available timer"));
                            let live = client.copy_stream("COPY items FROM STDIN");
                            let blocked = Builder::new(client).begin();
                            let free = timer.try_alarm().expect("rejected BEGIN leaves timer free");
                            assert!(matches!(
                                runtime.drive(blocked),
                                Ok(Err(reply::Error::Driver(cartel_pg::Error::RequestCapacity)))
                            ));
                            drop((free, live));
                            let mut out = MaybeUninit::uninit();
                            let group = client.run_group::<TextQuery, _, _, 1>([()], &mut out);
                            let failed = client.command("SELECT\0");
                            let _alarm = timer
                                .try_alarm()
                                .expect("rejected request leaves timer free");
                            let group = runtime
                                .drive(group)
                                .expect("disabled group driver")
                                .err()
                                .expect("group diagnostics disabled");
                            assert!(matches!(
                                group.cause(),
                                Some(reply::Error::Driver(cartel_pg::Error::GroupDisabled))
                            ));
                            let failure = runtime.drive(failed);
                            assert!(matches!(
                                failure,
                                Ok(Err(reply::Error::Driver(cartel_pg::Error::Request(
                                    encode::Error::StatementSqlNul { position: 6 }
                                ))))
                            ));
                        })
                    })
                }
            },
            |native| native.expect("application entry"),
        );

        let result = scoped.expect("application installation completed");
        (result.expect("application session completed"), reports)
    };
    assert!(
        events.events().expect("native reclamation").is_empty(),
        "unexpected events PostgreSQL operations: {events:?}"
    );
}

#[test]
fn typed_queries_free_timer() {
    let bytes = Database::text(7, b"retained");
    TcpScript::with(
        |socket| Database::serve_timers(socket, &bytes),
        |server| {
            let login = cartel_pg::Config::new("user".into(), "password".into(), "database".into())
                .expect("database credentials");
            let prepared = topology::try_new::<_, Env>(
                port::Port::<Database>::plan(login, Database::config().expect("database config")),
                server.addr(),
                Duration::from_millis(1),
                Duration::from_secs(1),
            )
            .expect("prepared PostgreSQL topology");
            let mut reports = Reports::<_>::new(prepared.0, [Id::fixed::<0>()]);
            ().run(
                prepared.0,
                (),
                (),
                &mut reports,
                |(), _, stage| {
                    let node = prepared.1;
                    {
                        let port::Node {
                            settings,
                            set,
                            plan,
                        } = node;
                        let (port, logic, ingress) = settings
                            .prepare(stage.driver())
                            .map_err(manifold::BuildError::Factory)?;
                        let port = pin!(port);
                        let port = port.as_ref().get_ref();
                        let host = port
                            .try_bind::<Env>(logic, ingress, plan, set, stage.driver())
                            .map_err(manifold::BuildError::Create)?;
                        Ok::<_, manifold::BuildError<port::Build>>({
                            let timer = stage.driver().driver_ref().timer();
                            Session::run_for(stage, host, GUARD, |runtime| {
                                let client = runtime.root_client();
                                runtime
                                    .drive(client.wait_ready())
                                    .expect("driver ready")
                                    .ok()
                                    .expect("PostgreSQL ready");
                                let mut alarms = Vec::new();
                                while let Ok(alarm) = timer.try_alarm() {
                                    alarms.push(alarm);
                                }
                                drop(alarms.pop().expect("last available timer"));

                                let invalid = runtime
                                    .drive(client.acquire())
                                    .expect("frame drive")
                                    .ok()
                                    .expect("request frame")
                                    .command("SELECT\0");
                                let acquired = runtime
                                    .drive(client.acquire())
                                    .expect("frame drive")
                                    .ok()
                                    .expect("request frame");
                                drop(invalid);
                                assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                                let mut stream = acquired.run_stream::<TextQuery, _, _>(());
                                drop(timer.try_alarm().expect("stream releases acquired timer"));
                                {
                                    assert!(matches!(
                                        runtime.drive(stream.next()),
                                        Ok(Ok(Some(_)))
                                    ));
                                    let _alarm = timer.try_alarm().expect("completed next timer");
                                }
                                assert!(matches!(runtime.drive(stream.next()), Ok(Ok(None))));
                                {
                                    let _alarm = timer.try_alarm().expect("completed stream timer");
                                    assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                                    assert!(matches!(runtime.drive(stream.next()), Ok(Ok(None))));
                                }

                                let acquired = runtime
                                    .drive(client.acquire())
                                    .expect("frame drive")
                                    .ok()
                                    .expect("request frame");
                                let one = acquired.run_first::<TextQuery, _, _, Row<'_, '_, _>>(());
                                assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                                let row = runtime.drive(one).expect("driver query");
                                assert!(
                                    row.is_ok(),
                                    "required query: {:?}",
                                    row.as_ref().err().map(reply::Error::kind)
                                );
                                let row = row.ok().expect("required row");
                                let alarm = timer.try_alarm().expect("completed run_one timer");
                                let view = row.decode().expect("retained required row");
                                assert_eq!((view.lease, view.name), (7, "retained"));
                                drop(row);
                                drop(alarm);

                                let mut first = pin!(Task::new(
                                    client.run_first::<TextQuery, _, _, Option<Row<'_, '_, _>>>(())
                                ));
                                let mut all = pin!(None);
                                assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                                runtime
                                    .drive(PollFn::new(|context| {
                                        let Poll::Ready(row) = context.poll(first.as_mut()) else {
                                            return Poll::Pending;
                                        };
                                        assert!(
                                            row.is_ok(),
                                            "optional query: {:?}",
                                            row.as_ref().err().map(reply::Error::kind)
                                        );
                                        let row = row
                                            .ok()
                                            .expect("optional query")
                                            .expect("optional row");
                                        let alarm =
                                            timer.try_alarm().expect("completed run_first timer");
                                        let view = row.decode().expect("retained optional row");
                                        assert_eq!((view.lease, view.name), (7, "retained"));
                                        drop(row);
                                        drop(alarm);

                                        all.as_mut().set(Some(Task::new(
                                            client.run_all::<TextQuery, _, _>(()),
                                        )));
                                        assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                                        assert!(context.work().remaining() >= 2);
                                        assert!(matches!(
                                            context.try_poll(
                                                all.as_mut().as_pin_mut().expect("next query"),
                                            ),
                                            PollResult::Polled(Poll::Pending)
                                        ));
                                        Poll::Ready(())
                                    }))
                                    .expect("driver query");
                                runtime
                                    .drive(client.next())
                                    .expect("notification driver")
                                    .ok()
                                    .expect("next request reached peer");
                                let mut all = all.as_mut().as_pin_mut().expect("next query");
                                let rows = runtime.drive(all.as_mut()).expect("driver query");
                                assert!(
                                    rows.is_ok(),
                                    "collection query: {:?}",
                                    rows.as_ref().err().map(reply::Error::kind)
                                );
                                let rows = rows.ok().expect("collection query");
                                let alarm = timer.try_alarm().expect("completed run_all timer");
                                let view = rows
                                    .iter()
                                    .next()
                                    .expect("collected row")
                                    .expect("decoded row");
                                assert_eq!((view.lease, view.name), (7, "retained"));
                                drop(rows);
                                drop(alarm);
                                let failure = runtime
                                    .drive(
                                        client
                                            .run_first::<TextQuery, _, _, Option<Row<'_, '_, _>>>(
                                                (),
                                            ),
                                    )
                                    .expect("late failure driver")
                                    .err()
                                    .expect("late Sync failure");
                                assert!(matches!(failure,
                                    reply::Error::Server(error)
                                        if error.fields().code().as_str() == "23505"
                                            && error.fields().message() == "duplicate"
                                ));
                            })
                        })
                    }
                },
                |native| native.expect("application entry"),
            )
            .expect("scoped PostgreSQL")
            .expect("application scope");
            assert!(
                reports.events().expect("native reclamation").is_empty(),
                "unexpected native recovery"
            );
            server
                .finish()
                .expect("script execution")
                .expect("PostgreSQL script");
        },
    )
    .expect("script listener");
}
