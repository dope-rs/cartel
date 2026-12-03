use common::{port::Queries, wire::auth};
use dope_test::harness::peer::TcpScript;

pub mod common;

#[test]
fn rejects_wire() {
    for (code, bytes, expected) in auth::REJECTED {
        TcpScript::with(
            |socket| auth::reject(socket, code, bytes),
            |server| {
                let error = Queries::startup(server.addr(), Queries::capacity(), |native| {
                    native
                        .expect("native runtime")
                        .expect("PostgreSQL installation")
                        .expect("PostgreSQL session")
                        .expect("PostgreSQL driver")
                })
                .expect("PostgreSQL topology");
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
