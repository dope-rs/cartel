use cartel_pg::api::traits::Stream as _;
use cartel_pg::api::{ExtractAll, ExtractFirst, results::Row};
use cartel_pg::schema::TypedQuery as _;
use cartel_pg::sql::Cursor as _;
use cartel_pg::{port::config, protocol::encode::Error::StatementSqlNul, reply};
use common::wire::checked::{Database, TextQuery, TextRow};
use common::{external::runtime::Operation, port::*, topology};
use dope::core::driver::schedule::app::PollResult;
use dope::core::driver::schedule::clock::timer::Exhausted;
use dope::manifold::timing::Throughput;
use dope_fiber::{
    session::Drive as _,
    task::{PollFn, Task},
};
use dope_test::harness::peer::TcpScript;
use std::mem::MaybeUninit;
use std::{net::SocketAddr, pin::pin, task::Poll};

pub mod common;

#[test]
fn timer_capacity_is_exact() {
    use cartel_pg::Error::{Deadline, GroupDisabled, Request, RequestCapacity};
    use reply::Error::Driver;

    let capacity = config::Capacities {
        admission_waiters: 1,
        ..Queries::ONE_INFLIGHT
    };
    topology::Scope::<_, Operation>::default().session::<false, _, _>(
        try_plan::<Database>(capacity).expect("database config"),
        SocketAddr::from(([127, 0, 0, 1], 0)),
        (1, 1_024),
        Throughput,
        |runtime, timer| {
            let client = runtime.root_client();
            let mut alarms = Queries::alarms(timer);
            let invalid = client.command("SELECT\0");
            let alarms = &mut alarms;
            let exchange = dope_fiber::fiber!('_ => async move {
                let invalid = invalid.await;
                let pending = client.command("SELECT 1");
                let begin = client.begin();
                assert!(matches!(
                    client.command("SELECT 1").await,
                    Err(Driver(Deadline(Exhausted::Slots)))
                ));
                let begin = begin.await;
                drop(pending);
                drop(alarms.pop().expect("last timer"));

                assert!(matches!(invalid, Err(Driver(Request(StatementSqlNul { position: 6 })))));
                assert!(matches!(begin, Err(Driver(Deadline(Exhausted::Slots)))));

                drop(alarms.pop().expect("available timer"));
                let live = client.acquire().await.map_err(Operation::from).expect("request frame");
                let blocked = client.begin();
                let free = timer.try_alarm().expect("rejected BEGIN leaves timer free");
                assert!(matches!(blocked.await, Err(Driver(RequestCapacity))));
                drop((free, live));
                alarms.push(timer.try_alarm().expect("released frame leaves timer free"));

                let mut out = MaybeUninit::uninit();
                let group = client.run_group::<TextQuery, _, _, 1>([()], &mut out);
                let failed = client.command("SELECT\0");
                let alarm = timer.try_alarm().expect("rejected request leaves timer free");
                let group = group.await.err().expect("group diagnostics disabled");
                assert!(matches!(group.cause(), Some(Driver(GroupDisabled))));
                assert!(matches!(failed.await, Err(Driver(Request(StatementSqlNul { position: 6 })))));
                alarm
            });
            let _alarm = runtime.drive((), exchange)?;
            Ok(())
        },
    )
    .map_err(|error| topology::describe("timer capacity", error))
    .expect("PostgreSQL session");
}

#[test]
fn typed_queries_free_timer() {
    let bytes = Database::text(7, b"retained");
    TcpScript::with(
        |socket| Database::serve_timers(socket, &bytes),
        |server| {
            topology::Scope::<_, Operation>::default().session::<false, _, _>(
                try_plan::<Database>(Database::CAPACITY).expect("database config"),
                server.addr(),
                (1, 1_000),
                Throughput,
                |runtime, timer| {
                    let client = Queries::try_ready(runtime)?;
                    let mut alarms = Queries::alarms(timer);
                    drop(alarms.pop().expect("last available timer"));

                    let invalid = try_drive(runtime, client.acquire())?.command("SELECT\0");
                    let acquired = try_drive(runtime, client.acquire())?;
                    drop(invalid);
                    assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                    let mut stream = TextQuery::stream::<_, _, _, _, _, (), _, _>(acquired, ());
                    drop(timer.try_alarm().expect("stream releases acquired timer"));
                    {
                        assert!(matches!(runtime.drive((), stream.next()), Ok(Ok(Some(_)))));
                        let _alarm = timer.try_alarm().expect("completed next timer");
                    }
                    assert!(matches!(runtime.drive((), stream.next()), Ok(Ok(None))));
                    {
                        let _alarm = timer.try_alarm().expect("completed stream timer");
                        assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                        assert!(matches!(runtime.drive((), stream.next()), Ok(Ok(None))));
                    }

                    let retained = |row: Row<'_, '_, TextRow>| {
                        let alarm = timer.try_alarm().expect("completed first row timer");
                        let view = row.decode().expect("retained row");
                        assert_eq!((view.lease, view.name), (7, "retained"));
                        drop((row, alarm));
                    };
                    let acquired = try_drive(runtime, client.acquire())?;
                    let one = TextQuery::run::<_, _, _, _, _, ExtractFirst<Row<'_, '_, _>>, (), _>(acquired, ());
                    assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                    retained(try_drive(runtime, one)?);

                    let mut first = pin!(Task::new(
                        TextQuery::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(client, ())
                    ));
                    let mut all = pin!(None);
                    assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                    runtime
                        .drive((), PollFn::new(|context| {
                            let Poll::Ready(row) = context.poll(first.as_mut()) else {
                                return Poll::Pending;
                            };
                            retained(row.map_err(Operation::from).expect("optional query").expect("optional row"));

                            all.as_mut()
                                .set(Some(Task::new(TextQuery::run::<_, _, _, _, _, ExtractAll<_>, (), _>(client, ()))));
                            assert!(matches!(timer.try_alarm(), Err(Exhausted::Slots)));
                            assert!(context.work().remaining() >= 2);
                            assert!(matches!(
                                context.try_poll(all.as_mut().as_pin_mut().expect("next query"),),
                                PollResult::Polled(Poll::Pending)
                            ));
                            Poll::Ready(())
                        }))?;
                    try_drive(runtime, client.next())?;
                    let all = all.as_mut().as_pin_mut().expect("next query");
                    let rows = try_drive(runtime, all)?;
                    let alarm = timer.try_alarm().expect("completed run_all timer");
                    let view = rows
                        .iter()
                        .next()
                        .expect("collected row")
                        .expect("decoded row");
                    assert_eq!((view.lease, view.name), (7, "retained"));
                    drop((rows, alarm));
                    let failure = runtime
                        .drive((), TextQuery::run::<_, _, _, _, _, ExtractFirst<Option<Row<'_, '_, _>>>, (), _>(client, ()))?
                        .err().expect("late Sync failure");
                    assert!(matches!(failure.kind(),
                        reply::Kind::Server(fields) if (fields.code.as_str(), fields.message) == ("23505", "duplicate")
                    ));
                    drop(failure);
                    let mut rows = TextQuery::cursor(client, ());
                    let row = try_drive(runtime, rows.next())?.expect("first row");
                    assert_eq!(row.name, "retained");
                    let late = runtime.drive((), rows.finish())?;
                    assert!(matches!(late, Err(error) if matches!(error.kind(),
                        reply::Kind::Server(fields) if fields.code.as_str() == "23505"
                    )));
                    Ok(())
                },
            )
            .map_err(|error| topology::describe("typed query timers", error))
            .expect("PostgreSQL session");
            server
                .finish()
                .expect("script execution")
                .expect("PostgreSQL script");
        },
    )
    .expect("script listener");
}
