use crate::common::{
    external::runtime::Operation,
    port::{Empty, Queries},
    wire::auth,
};
use cartel_pg::port::{Port, config::Config};
use dope_test::harness::peer::TcpScript;

#[test]
fn rejects_wire() {
    let limits = <Config>::new(Queries::CAPACITY).expect("port capacity");
    for (code, bytes, expected) in auth::REJECTED {
        TcpScript::with(
            |socket| auth::Message(code, bytes).reject(socket),
            |server| {
                let login = Queries::try_config().expect("credentials");
                let plan = Port::<Empty>::plan(login, limits.clone());
                let Err(Operation::Driver(error)) =
                    Queries::startup(server, plan).expect("SCRAM peer")
                else {
                    panic!("SCRAM driver failure")
                };
                assert_eq!(format!("{error:?}"), expected);
            },
        )
        .expect("SCRAM peer");
    }
}
