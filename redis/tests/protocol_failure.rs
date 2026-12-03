use cartel_redis::{protocol, value::reply};
use common::{command::list::try_config, session::held::PING, topology};
use dope_test::{
    fibers,
    harness::{GUARD, peer, peer::AcceptScript},
};

pub mod common;

#[test]
fn retains_invalid_facts() {
    for bytes in [
        b":12x\r\n".as_slice(),
        b"$1000\r\n".as_slice(),
        b"*1000000000\r\n".as_slice(),
    ] {
        AcceptScript::with(
            move |peer| {
                let socket = peer.accept()?;
                socket.read_wait(Some(GUARD))?;
                let mut request = [0; PING.len()];
                socket.read_exact(&mut request)?;
                assert_eq!(request, PING);
                socket.write_all(bytes)?;
                assert_eq!(socket.read(&mut request[..1])?, 0);
                Ok::<_, peer::Error>(())
            },
            |server| {
                let reports = topology::Prepared::try_from((
                    try_config(1).expect("Redis configuration"),
                    server.addr(),
                ))
                .expect("Redis topology")
                .run(
                    |runtime| {
                        let redis = runtime.root_client();
                        let result = fibers::TEST
                            .try_run(runtime, redis.command::<(), _>(&[b"PING"]))
                            .expect("drive rejected response");
                        assert!(match (bytes[0], result) {
                            (
                                b':',
                                Err(reply::Failure::Control(cartel_redis::Error::Protocol(
                                    protocol::Error::Number {
                                        line: protocol::Line::Integer,
                                        cause:
                                            protocol::Number::Byte {
                                                offset: 3,
                                                actual: b'x',
                                            },
                                    },
                                ))),
                            ) => true,
                            (
                                b'$',
                                Err(reply::Failure::Control(
                                    cartel_redis::Error::ResponseFrameCapacity(error),
                                )),
                            ) => error.required().get() == 1009 && error.capacity().get() == 128,
                            (
                                b'*',
                                Err(reply::Failure::Control(
                                    cartel_redis::Error::ResponseValueCapacity(error),
                                )),
                            ) => {
                                error.required().get() == 1_000_000_001
                                    && error.capacity().get() == 8
                            }
                            _ => false,
                        });
                    },
                    |native| {
                        native
                            .expect("native runtime")
                            .expect("Redis build")
                            .expect("Redis session")
                    },
                );
                assert!(reports.events().expect("reclamation events").is_empty());
                assert!(
                    matches!(server.finish(), Ok(Ok(()))),
                    "Redis peer completion"
                );
            },
        )
        .expect("spawn Redis peer");
    }
}
