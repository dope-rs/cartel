use common::topology::diagnostic;
use common::{port::Queries, wire::auth};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn rejects_wire() {
    for (code, bytes, expected) in auth::REJECTED {
        TcpScript::with(
            |socket| auth::Message(code, bytes).reject(socket),
            |server| {
                let error = Queries::startup(server.addr(), Queries::capacity())
                    .map_err(diagnostic)
                    .expect("PostgreSQL topology")
                    .expect("PostgreSQL driver");
                assert_eq!(
                    format!("{:?}", error.expect("SCRAM driver failure")),
                    expected
                );
                server
                    .finish()
                    .expect("SCRAM peer execution")
                    .expect("SCRAM peer protocol");
            },
        )
        .expect("SCRAM peer");
    }
}
