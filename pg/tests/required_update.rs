use cartel_pg::{port, protocol::Reason, reply, schema::TypedQuery as _};
use dope::core::executor::task::{Join, Task};
use dope::manifold::timing::Throughput;
use dope_test::{fibers, harness::peer::TcpScript};
use std::pin::pin;

use common::{
    port::Queries,
    required::{Case, Database, Item, ItemRename},
    topology,
};

pub mod common;

#[test]
fn required_update() {
    assert_eq!(ItemRename::N_RESULT_COLS, 0);
    assert_eq!(
        ItemRename::SQL,
        "UPDATE \"items\" AS q0_0 SET \"name\" = $2 WHERE q0_0.\"id\" = $1"
    );
    for case in [Case::Settle, Case::Malformed, Case::Empty] {
        TcpScript::with(move |listener| case.serve(listener), |server| {
            let plan = port::Port::<Database>::plan(
                Queries::try_config().expect("credentials"),
                Queries::try_cancel().expect("capacity"),
            );
            topology::try_run(plan,server.addr(),(1, 1_000),Throughput,|runtime| {
                let client = runtime.root_client();
                runtime.drive(client.wait_ready()).expect("ready driver")
                    .as_ref().map_err(reply::Error::kind).expect("PostgreSQL ready");
                if matches!(case, Case::Settle) {
                    for late in [false, true] {
                        let input = String::from("next");
                        let query = client.acquire();
                        let query = runtime.drive(query).expect("admission driver")
                            .map_err(|error| format!("{:?}", error.kind())).expect("request frame");
                        let first = Item::rename(query, 1, &input);
                        drop(input);
                        let mut first = pin!(Task::new(first));
                        assert!(runtime.drive(fibers::TEST.poll_once(first.as_mut())).expect("poll driver").is_none());
                        let marker = runtime.drive(client.next()).expect("marker driver");
                        let channel = marker.as_ref().map_err(reply::Error::kind).expect("notification").channel();
                        assert_eq!(channel, "required");
                        drop(marker);
                        assert!(runtime.drive(fibers::TEST.poll_once(first.as_mut())).expect("pending driver").is_none());
                        let (first, second) = runtime.drive(Join::new(first.as_mut(), Item::rename(client, 2, "after"))).expect("pipeline driver");
                        if late {
                            assert!(matches!(first, Err(reply::Error::Server(error)) if error.fields().code().as_str() == "23505"));
                        } else {
                            assert!(matches!(first, Err(reply::Error::Driver(cartel_pg::Error::NotFound))));
                        }
                        assert!(second.is_ok());
                    }
                    {
                        let mut detached = pin!(Task::new(Item::rename(client, 1, "cancel")));
                        assert!(runtime.drive(fibers::TEST.poll_once(detached.as_mut())).expect("detach driver").is_none());
                        runtime.drive(client.next()).expect("marker driver")
                            .as_ref().map_err(reply::Error::kind).expect("notification");
                    }
                    assert!(runtime.drive(Item::rename(client, 2, "after cancel")).expect("reused driver").is_ok());
                    assert!(runtime.drive(client.run_command::<ItemRename, _, _, false>((1, "optional"))).expect("ordinary driver").is_ok());
                } else {
                    let result = runtime.drive(Item::rename(client, 1, "bad")).expect("failure driver");
                    assert!(match (case, result) {
                        (Case::Malformed, Err(reply::Error::Driver(cartel_pg::Error::Protocol(Reason::ControlPayload { tag: b'C', actual })))) => actual.get() == 10,
                        (Case::Empty, Err(reply::Error::Driver(cartel_pg::Error::UnexpectedReadyMessage(b'I')))) => true,
                        _ => false,
                    });
                }
            }).map_err(topology::diagnostic).expect("PostgreSQL topology");
            server.finish().expect("peer lifecycle").expect("peer protocol");
        }).expect("peer");
    }
}
