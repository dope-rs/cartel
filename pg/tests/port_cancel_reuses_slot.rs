use crate::common::postgres::{
    Error, Frame, read_empty,
    startup::{self, Stream as _},
};
use cartel_pg::api::tx::Builder;
use cartel_pg::{api, api::tx::control::error::Kind, port};
use common::{port::*, topology};
use dope::core::executor::task::Join;
use dope::manifold::timing::Throughput;
use dope_test::fibers;
use dope_test::harness::peer;
use std::time::Duration;

pub mod common;

#[test]
fn cancel_reuses_slot() {
    peer::AcceptScript::with(
        |listener| {
            const PID: i32 = 0x1020_3040;
            const SECRET: i32 = 0x5060_7080;

            let mut primary = listener.accept_in(Some(Duration::from_secs(1)))?;
            primary.try_start(Some((PID, SECRET)))?;

            read_empty(&primary, b'S')?;
            primary.write_all(&Frame::new(b'C', b"BEGIN\0").encode())?;
            primary.write_all(&Frame::new(b'Z', b"T").encode())?;

            {
                let cancel = listener.accept_in(Some(Duration::from_secs(1)))?;
                let mut frame = [0_u8; 16];
                cancel.read_exact(&mut frame)?;
                let expected = [16, 80_877_102, PID, SECRET].map(i32::to_be_bytes);
                if frame.as_slice() != expected.as_flattened() {
                    return Err(Error::UnexpectedRequest);
                }
            }

            read_empty(&primary, b'S')?;
            primary.write_all(&Frame::new(b'C', b"ROLLBACK\0").encode())?;
            primary.write_all(startup::IDLE)?;

            primary.read_closed()?;
            if listener.try_accept()?.is_some() {
                return Err(Error::UnexpectedRequest);
            }
            Ok::<_, Error>(())
        },
        |server| {
            let config = Queries::try_cancel().expect("cancel config");
            {
                let plan = port::Port::<Queries>::plan(
                    Queries::try_config().expect("database config"),
                    config,
                );
                topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                    let client: api::Client<'_, '_, '_, _> = runtime.root_client();

                    assert!(
                        matches!(runtime.drive(client.wait_ready()), Ok(Ok(()))),
                        "PostgreSQL connection ready"
                    );
                    let tx = runtime
                        .drive(Builder::new(client).begin())
                        .expect("runtime")
                        .ok()
                        .expect("tx");
                    let token = tx.cancel_token().expect("backend key data");
                    assert!(
                        matches!(
                            runtime.drive(fibers::TEST.poll_once(token.cancel())),
                            Ok(None)
                        ),
                        "first cancel must be dropped from the queued state"
                    );
                    let (first, second) = runtime
                        .drive(Join::new(token.cancel(), token.cancel()))
                        .expect("cancellation runtime");
                    assert!(matches!(first, Ok(())), "reused cancel slot");
                    assert!(
                        second.as_ref().is_err_and(|error| matches!(
                            error.kind(),
                            Kind::Capacity { target, slots }
                                if target == token.target() && slots.get() == 1
                        )),
                        "the active cancellation retains the only buffer"
                    );
                    assert!(
                        matches!(runtime.drive(tx.rollback()), Ok(Ok(()))),
                        "rollback"
                    );
                })
                .map_err(topology::diagnostic)
                .expect("PostgreSQL topology");
            }
            server
                .finish()
                .expect("cancel peer")
                .expect("cancel protocol");
        },
    )
    .expect("cancel listener");
}
