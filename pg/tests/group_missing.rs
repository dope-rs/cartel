use std::mem::MaybeUninit;
use std::num::NonZero;

use cartel_pg::{api::results::group::Outcome, port, reply};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer::TcpScript;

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
fn missing_keeps_rows() {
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
            let config = Queries::try_groups(NonZero::<usize>::MIN, NonZero::<usize>::MIN)
                .expect("group config");
            let plan =
                port::Port::<Database>::plan(Queries::try_config().expect("credentials"), config);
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
                    let mut held = MaybeUninit::uninit();
                    let pending = client.run_group::<TextQuery, _, _, 1>([()], &mut held);
                    let mut denied = MaybeUninit::uninit();
                    let refused = runtime.drive(client.run_group::<TextQuery, _, _, 1>([()], &mut denied));
                    assert!(matches!(refused, Ok(Err(group)) if matches!(
                        group.cause(), Some(reply::Error::Driver(cartel_pg::Error::GroupOwnerCapacity))
                    ) && group.sync().is_none() && group.outcomes().all(|step| matches!(step, Outcome::Unobserved)) && group.outcome(1).is_none()));
                    drop(pending);
                    let mut out = MaybeUninit::uninit();
                    let failure = runtime
                        .drive(client.run_group::<TextQuery, _, _, 3>([(); 3], &mut out))
                        .expect("group driver")
                        .err()
                        .expect("missing row")
                        .into_inner();
                    let mut later = MaybeUninit::uninit();
                    let next = runtime
                        .drive(client.run_group::<TextQuery, _, _, 1>([()], &mut later))
                        .expect("next group driver")
                        .ok()
                        .expect("next group");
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
                },
            ).map_err(topology::diagnostic)
            .expect("PostgreSQL topology");
            server
                .finish()
                .expect("peer execution")
                .expect("peer protocol");
        },
    )
    .expect("group peer");
}
