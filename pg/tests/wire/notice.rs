use crate::common::postgres::{accept::Listener as _, notice, startup::Stream};
use crate::common::{external::runtime::Operation, port::*, topology};
use cartel_pg::port::{Port, config::Config};
use dope::manifold::timing::Throughput;
use dope_fiber::session::Drive as _;
use dope_test::harness::peer::AcceptScript;
use std::iter;

#[test]
fn retains_fields_and_pid() -> Result<(), topology::Failure> {
    AcceptScript::with(
        |peer| {
            let socket = peer.try_start(None, None).expect("peer handshake");
            socket.notify(&notice::SEED).expect("notification frames");
            for (cases, ..) in notice::BATCHES {
                socket.notify_batch(cases).expect("notification fence");
            }
            while socket.peek(&mut [0]).expect("notification round") != 0 {
                socket.notify_batch(&notice::BUDGET).expect("budget fence");
            }
        },
        |server| {
            let mut capacity = Queries::ONE_INFLIGHT;
            capacity.admission_waiters = 1;
            capacity.requests.frame_bytes = 512;
            capacity.responses.bytes = 512;
            capacity.notifications.items = 3;
            capacity.notifications.bytes = 10;
            let config = Config::new(capacity).expect("notification configuration");
            let (_, channel, payload) = notice::BUDGET[0];
            let retained = config.memory_bound().ingress.retained.bytes();
            let attempts = retained / (channel.len() + payload.len()) + 1;
            let plan = Port::<Empty>::plan(Queries::try_config().expect("credentials"), config);
            topology::try_run(plan, server.addr(), (1, 1_024), Throughput, |runtime| {
                let client = runtime.root_client();
                runtime.drive((), dope_fiber::fiber!('_ => async move {
                    client.wait_ready().await?;
                    for (cases, range, dropped) in
                        iter::once((&notice::SEED[..], 0..notice::SEED.len(), 0))
                            .chain(notice::BATCHES)
                    {
                        if dropped != 0 {
                            client.command(notice::COMMAND).await?;
                        }
                        assert_eq!(client.dropped(), dropped);
                        for index in range {
                            let item = client.next().await?;
                            assert_eq!((item.pid(), item.channel(), item.payload()), cases[index]);
                        }
                    }
                    let dropped = client.dropped();
                    let mut held = Vec::new();
                    for _ in 0..attempts {
                        client.command(notice::COMMAND).await?;
                        if client.dropped() != dropped {
                            break;
                        }
                        held.push(client.next().await?);
                    }
                    assert_eq!(client.dropped(), dropped + 1);
                    drop(held);
                    client.command(notice::COMMAND).await?;
                    let item = client.next().await?;
                    assert_eq!((item.pid(), item.channel(), item.payload()), notice::BUDGET[0]);
                    Ok::<_, cartel_pg::reply::Error<'_>>(())
                })).expect("notification driver").map_err(Operation::from).expect("notification exchange");
            })?;
            server.finish()?;
            Ok(())
        },
    )
    .expect("spawn notification peer")
}
