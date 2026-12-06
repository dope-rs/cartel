use cartel_pg::{Error::ServerFinal, protocol::Reason::SignatureMismatch, reply::Error::Driver};
use cartel_pg::{api, port, port::config};
use common::{port::Queries, topology, wire::auth};
use dope::manifold::timing::Throughput;
use dope_test::harness::peer;
use std::iter;
use unicode_normalization::UnicodeNormalization as _;

pub mod common;

#[test]
fn authenticates_peers() -> Result<(), topology::Failure> {
    let marks = format!("A{}{}", "\u{315}".repeat(512), "\u{300}".repeat(512));
    let nfkc = marks.nfkc().collect::<String>();
    let ascii = "p".repeat(127);
    let unicode = auth::PASSWORDS
        .into_iter()
        .chain(iter::once((marks.as_str(), Some(nfkc.as_str()), 21)))
        .map(|(password, value, salt)| {
            let bytes = value.unwrap_or(password).as_bytes();
            (password, bytes, salt, auth::ROUNDS, true)
        });
    let lengths = [
        (0, 51, 4_096, true),
        (64, 52, 4_096, true),
        (65, 59, 4_096, true),
        (119, 60, 4_097, true),
        (120, 9, 100_000, true),
        (127, 15, 100_000, true),
        (1, 21, 4_096, false),
    ]
    .into_iter()
    .map(|(size, salt, rounds, valid)| {
        let password = &ascii[..size];
        (password, password.as_bytes(), salt, rounds, valid)
    });
    for (index, (password, prepared, salt, rounds, valid)) in unicode.chain(lengths).enumerate() {
        let count = if index == 0 { auth::CONNECTIONS } else { 1 };
        let scram = auth::Scram {
            password: prepared,
            salt: &auth::SALT[..salt],
            rounds,
            valid,
        };
        peer::AcceptScript::with(
            |listener| scram.serve(listener, count),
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
                let login =
                    cartel_pg::Config::new("user".into(), password.to_owned(), "database".into())
                        .expect("valid PostgreSQL credentials");
                {
                    let plan = port::Port::<Queries>::plan(login, limits);
                    topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                        let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                        let result = runtime.drive(client.wait_ready()).expect("SCRAM driver");
                        assert!(matches!(
                            (valid, result),
                            (true, Ok(())) | (false, Err(Driver(ServerFinal(SignatureMismatch))))
                        ));
                        assert!(valid || client.live_count() == 0);
                    })?;
                }
                server
                    .finish()
                    .expect("SCRAM peer server")
                    .expect("SCRAM peer protocol");
                Ok(())
            },
        )
        .expect("SCRAM peer worker")?;
    }
    Ok(())
}
