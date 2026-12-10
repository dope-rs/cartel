use std::mem::MaybeUninit;

use cartel_pg::{api::results::group::Outcome, port::config::DEFAULT_OPERATION_WINDOW, reply};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::TcpScript;
use o3::mem::slot::raw::Vacant;

use common::{
    port::Queries,
    postgres::{
        Frame, read_empty,
        startup::{self, Stream as _},
    },
    topology,
    wire::checked::{Database, TextQuery},
};

pub mod common;

#[test]
fn missing_keeps_rows() -> Result<(), topology::Failure> {
    TcpScript::with(
        |socket| {
            Database::begin(socket)?;
            Database::complete(socket, 3, b"first")?;
            socket.write_all(&Frame::new(b'2', &[]).encode())?;
            socket.write_all(&Frame::new(b'C', b"SELECT 0\0").encode())?;
            Database::complete(socket, 7, b"last")?;
            socket.write_all(startup::IDLE)?;
            read_empty(socket, b'S')?;
            Database::complete(socket, 11, b"next")?;
            socket.write_all(startup::IDLE)?;
            socket.read_closed()
        },
        |server| {
            let plan = Queries::try_groups::<Database>(Queries::MIN_GROUPS, DEFAULT_OPERATION_WINDOW)
                .expect("group config");
            topology::try_run(
                plan,
                server.addr(),
                (1, 1_000),
                Throughput,
                |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let single = &mut MaybeUninit::uninit();
                    let denied = &mut MaybeUninit::uninit();
                    let out = &mut MaybeUninit::uninit();
                    let moved = &mut MaybeUninit::uninit();
                    runtime.drive((), dope_fiber::fiber!('_ => async move {
                        let pending = client.run_group::<TextQuery, _, _, 1>([()], single);
                        let refused = client.run_group::<TextQuery, _, _, 1>([()], denied).await;
                        assert!(matches!(refused, Err(group) if
                            matches!(group.cause(), Some(reply::Error::Driver(cartel_pg::Error::GroupOwnerCapacity)))
                            && group.sync().is_none()
                            && group.outcomes().all(|step| matches!(step, Outcome::Unobserved))
                            && group.outcome(1).is_none()));
                        drop(pending);
                        let group = client.run_group::<TextQuery, _, _, 3>([(); 3], out).await
                            .err().expect("missing row");
                        let failure = Vacant::new(moved).insert(group.into_inner());
                        let next = client.run_group::<TextQuery, _, _, 1>([()], single).await
                            .ok().expect("next group");
                        assert_eq!(next[0].decode().expect("next row").lease, 11);
                        assert!(matches!(failure.sync(), Some(Ok(()))));
                        assert!(failure.diagnostics().is_empty());
                        assert!(failure.cause().is_none());
                        assert!(matches!([0, 1, 2].map(|i| failure.outcome(i).expect("command")), [
                            Outcome::Completed(first),
                            Outcome::Failed(error),
                            Outcome::Completed(last),
                        ] if matches!(error.kind(), reply::Kind::Driver(cartel_pg::Error::NotFound))
                            && first.decode().expect("first row").lease == 3
                            && last.decode().expect("last row").lease == 7));
                    })).expect("group driver");
                },
            )?;
            server.finish()??;
            Ok(())
        },
    )
    .expect("group peer")
}
