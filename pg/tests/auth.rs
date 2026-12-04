use cartel_pg::{Error::ServerFinal, protocol::Reason::SignatureMismatch, reply::Error::Driver};
use cartel_pg::{api, port, port::config};
use common::{port::Queries, topology, wire::auth};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer;

pub mod common;

#[test]
fn authenticates_peers() {
    for (index, (password, prepared, salt, rounds, valid)) in auth::passwords().enumerate() {
        let count = if index == 0 { auth::CONNECTIONS } else { 1 };
        peer::AcceptScript::with(
            move |listener| auth::serve(listener, &prepared, salt, rounds, count, valid),
            |server| {
                let limits = config::Config::new(config::Capacities {
                    connections: count,
                    inflight: count,
                    admission_waiters: count,
                    requests: config::Request {
                        frames: count,
                        frame_bytes: 512,
                    },
                    responses: config::Response {
                        items: count,
                        bytes: count * 512,
                        frame_bytes: 512,
                    },
                    notifications: config::Notification {
                        items: 1,
                        bytes: 128,
                    },
                });
                let limits: config::Config = limits.expect("valid pg configuration");
                let login = cartel_pg::Config::new("user".into(), password, "database".into())
                    .expect("valid PostgreSQL credentials");
                {
                    let plan = port::Port::<Queries>::plan(login, limits);
                    topology::try_run(
                        plan,
                        server.addr(),
                        (1, 1_024),
                        Throughput,
                        |runtime| {
                            let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                            let result = runtime.drive(client.wait_ready()).expect("SCRAM driver");
                            assert!(matches!(
                                (valid, result),
                                (true, Ok(()))
                                    | (false, Err(Driver(ServerFinal(SignatureMismatch))))
                            ));
                            assert!(valid || client.live_count() == 0);
                        },
                        |native| {
                            native
                                .expect("native runtime")
                                .expect("PostgreSQL installation")
                                .expect("PostgreSQL session")
                        },
                    )
                    .expect("PostgreSQL topology");
                }
                server.finish().expect("SCRAM peer server");
            },
        )
        .expect("SCRAM peer worker");
    }
}
