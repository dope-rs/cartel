use common::{port::Queries, topology, wire::auth};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn rejects_wire() {
    for (code, bytes, expected) in auth::REJECTED {
        TcpScript::with(
            |socket| auth::reject(socket, code, bytes),
            |server| {
                let error = topology::startup_driver_error(server.addr(), Queries::cancel_capacity());
                assert_eq!(format!("{:?}", error.expect("SCRAM driver failure")), expected);
                server
                    .finish()
                    .expect("SCRAM peer execution")
                    .expect("SCRAM peer protocol");
            },
        )
        .expect("SCRAM peer");
    }
}
