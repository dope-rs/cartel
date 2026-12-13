use crate::common::{Probe as _, Yield};
use cartel_pg::{
    api::Client,
    port::ready::{LeastLoad, PickPolicy, Policy},
};
use common::{
    external::runtime::Operation,
    port::{Empty, Queries, try_plan},
};
use common::{postgres::accept::Listener as _, topology};
use dope::manifold::timing::Throughput;
use dope_fiber::{session::Drive as _, task::Task};
use dope_test::{harness::peer::AcceptScript, turn};
use std::{
    pin::pin,
    time::{Duration, Instant},
};

pub mod common;

#[test]
fn least_inflight_selects() -> Result<(), topology::Failure> {
    for initial in [2, 3] {
        select::<LeastLoad>(initial, 1, |_, _| {})?;
    }
    select::<PickPolicy>(3, 0, |client, next| {
        let policy = client.policy();
        assert_ne!(policy.get(), next);
        policy.set(next);
        assert_eq!(policy.get(), next);
    })
}

fn select<P: Policy + 'static>(
    initial: usize,
    selected: usize,
    switch: impl Fn(&Client<'_, '_, '_, (Empty, P)>, PickPolicy),
) -> Result<(), topology::Failure> {
    AcceptScript::with(
        move |listener| listener.least_loaded(initial, selected),
        |server| {
            let mut capacity = Queries::slots(2, 4);
            capacity.responses.bytes = 512;
            let plan = try_plan::<(Empty, P)>(capacity).expect("valid pg configuration");
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = runtime.root_client();
                let mut pending = pin!(None);
                runtime.drive((), dope_fiber::fiber!('_ => async move {
                    let deadline = Instant::now() + Duration::from_secs(1);
                    while client.live_count() == 0 {
                        assert!(Instant::now() < deadline, "first connection ready");
                        Yield::new().await;
                    }
                    {
                        pending.set(Some(Task::new(client.command("SELECT 1"))));
                        let mut first = pending.as_mut().as_pin_mut().expect("first request");
                        assert!(turn::TEST.poll_once(first.as_mut()).await.is_none());
                        for _ in 1..initial {
                            assert!(turn::TEST.poll_once(client.command("SELECT 1")).await.is_none());
                        }
                        client.wait_ready().await.map_err(Operation::from).expect("both connections ready");
                        switch(&client, PickPolicy::LeastInflight);
                        assert!(turn::TEST.poll_once(client.command("SELECT 1")).await.is_none());
                        if initial == 3 {
                            first.as_mut().await.map_err(Operation::from).expect("first request settled");
                        }
                    }
                    pending.set(None);
                    switch(&client, PickPolicy::RoundRobin);
                    client.command("SELECT 1").await.map_err(Operation::from).expect("selected connection");
                })).expect("selection driver");
            })?;
            server.finish()?.map_err(topology::Failure::from)
        },
    )
    .expect("selection listener")
}
