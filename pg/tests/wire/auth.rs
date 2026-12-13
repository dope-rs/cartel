use crate::common::port::{Empty, Queries};
use crate::common::{topology, wire::auth};
use cartel_pg::{Error::ServerFinal, protocol::Reason::SignatureMismatch, reply::Error::Driver};
use cartel_pg::{api, port, port::config};
use dope::manifold::timing::Throughput;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer;
use std::iter;
use unicode_normalization::UnicodeNormalization as _;

#[test]
fn verify_proof() -> Result<(), topology::Failure> {
    let marks = format!("A{}{}", "\u{315}".repeat(512), "\u{300}".repeat(512));
    let nfkc = marks.nfkc().collect::<String>();
    let ascii = "p".repeat(127);
    let unicode = auth::PASSWORDS
        .into_iter()
        .chain(iter::once((marks.as_str(), Some(nfkc.as_str()), 21)))
        .map(|(password, val, salt)| {
            let bytes = val.unwrap_or(password).as_bytes();
            (password, bytes, salt, auth::ROUNDS, true)
        });
    let lens = [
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
    for (idx, (password, prepared, salt, rounds, valid)) in unicode.chain(lens).enumerate() {
        let count = if idx == 0 { auth::CONNECTIONS } else { 1 };
        let scram = auth::Scram {
            password: prepared,
            salt: &auth::SALT[..salt],
            rounds,
            valid,
        };
        peer::AcceptScript::with(
            |listener| scram.serve(listener, count),
            |server| {
                let mut cap = Queries::CAPACITY;
                cap.connections = count;
                cap.inflight = count;
                cap.admission_waiters = count;
                cap.requests.frames = count;
                cap.responses = config::Response {
                    items: count,
                    bytes: count * 512,
                    frame_bytes: 512,
                };
                let limits: config::Config =
                    config::Config::new(cap).expect("valid pg configuration");
                let login = cartel_pg::Config::try_new(
                    "user".into(),
                    password.to_owned(),
                    "database".into(),
                )
                .expect("valid PostgreSQL credentials");
                {
                    let plan = port::Port::<Empty>::plan(login, limits);
                    topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |rt| {
                        let client: api::Client<'_, '_, '_, _> = rt.root_client();

                        let result = rt.drive((), client.wait_ready()).expect("SCRAM driver");
                        assert!(matches!(
                            (valid, result),
                            (true, Ok(())) | (false, Err(Driver(ServerFinal(SignatureMismatch))))
                        ));
                        assert!(valid || client.live_count() == 0);
                    })?;
                }
                server.finish()?.map_err(topology::Failure::from)
            },
        )
        .expect("SCRAM peer worker")?;
    }
    Ok(())
}
