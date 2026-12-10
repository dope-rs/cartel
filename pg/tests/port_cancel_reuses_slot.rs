use crate::common::postgres::{Error, accept::Listener as _, retire, startup::Stream as _};
use cartel_pg::api::tx::control::error::Kind;
use common::{port::*, topology};
use dope::core::executor::task::Join;
use dope::manifold::timing::Throughput;
use dope_test::fibers;
use dope_test::harness::peer;
use std::time::Duration;

pub mod common;

#[test]
fn cancel_reuses_slot() -> Result<(), topology::Failure> {
    peer::AcceptScript::with(
        |listener| {
            const PID: i32 = 0x1020_3040;
            const SECRET: i32 = 0x5060_7080;

            let primary = listener.try_start(Some(Duration::from_secs(1)), Some((PID, SECRET)))?;
            primary.sync(retire::BEGUN)?;

            {
                let cancel = listener.accept_in(Some(Duration::from_secs(1)))?;
                let mut frame = [0_u8; 16];
                cancel.read_exact(&mut frame)?;
                let expected = [16, 80_877_102, PID, SECRET].map(i32::to_be_bytes);
                if frame.as_slice() != expected.as_flattened() {
                    return Err(Error::UnexpectedRequest);
                }
            }

            primary.sync(retire::ROLLED_BACK)?;

            primary.read_closed()?;
            if listener.try_accept()?.is_some() {
                return Err(Error::UnexpectedRequest);
            }
            Ok::<_, Error>(())
        },
        |server| {
            {
                let plan = try_plan::<Empty>(Queries::CAPACITY).expect("cancel config");
                topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                    let client = Queries::try_ready(runtime).expect("PostgreSQL ready");
                    let tx = runtime
                        .drive((), client.begin())
                        .expect("runtime")
                        .expect("tx");
                    let token = tx.cancel_token().expect("backend key data");
                    assert!(
                        matches!(
                            runtime.drive((), fibers::TEST.poll_once(token.cancel())),
                            Ok(None)
                        ),
                        "first cancel must be dropped from the queued state"
                    );
                    let (first, second) = runtime
                        .drive((), Join::new(token.cancel(), token.cancel()))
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
                        matches!(runtime.drive((), tx.rollback()), Ok(Ok(()))),
                        "rollback"
                    );
                })?;
            }
            server.finish()??;
            Ok(())
        },
    )
    .expect("cancel listener")
}
