use cartel_pg::{
    api::{Client, tx::control::error::Kind},
    reply,
};
use common::{
    Probe as _,
    external::runtime::Operation,
    port::*,
    postgres::{
        SELECT_ONE_IDLE, group, retire,
        startup::{AUTH_OK, Request},
    },
    topology,
    wire::checked::{Database, MixedRow},
};
use dope::{
    core::{
        client::provider::Bind as _,
        driver::route::table::conn::Capacity,
        executor::session::OBSERVE,
        io::socket,
        topology::lending::Error::{Build, Run},
    },
    manifold::network::wire::Identity,
    net::unix::Unix,
};
use dope_fiber::task::{Join, Race};
use dope_test::{
    harness::{GUARD, support::file::Directory},
    turn,
};
use o3::base::Either;
use std::time::Duration;

const KEY_READY: &[u8] = b"K\0\0\0\x0c\x10\x20\x30\x40\x50\x60\x70\x80Z\0\0\0\x05I";
const CANCELLED: &[u8] = b"E\0\0\0\x25SERROR\0VERROR\0C57014\0Mcancelled\0\0Z\0\0\0\x05E";

pub mod common;

#[test]
fn cancel_reuses_slot() -> Result<(), topology::Failure> {
    let root = Directory::try_new("pg", |result| result.expect("socket cleanup"))
        .expect("socket directory");
    let address = socket::Unix::from_path(&root.path().join("s")).expect("Unix address");
    let bound = address.listen().expect("Unix listener");
    let peer = topology::Peer::new(bound, Capacity::fixed::<3>());
    let plan = try_plan::<Database>(Queries::REPLY_CAPACITY).expect("cancel config");
    peer.pair::<Unix, Identity, _>(
        plan,
        Duration::from_secs(1),
        |stage, pg, pending, db, listener| {
            let host = pg
                .bind((pending, db), stage.driver())
                .map_err(|error| Build(topology::Setup::Bind(error)))?;
            let peer = listener.handle();
            OBSERVE
                .run(stage, topology::App::new(host, listener), GUARD, |runtime| {
                    let client = runtime.client(topology::App::connector);
                    let exchange = dope_fiber::fiber!('_ => async move {
                        let mut io = peer.accept().await.ok().expect("primary");
                        assert!(Request::Startup.try_reply(&mut io, AUTH_OK).await.is_ok());
                        assert!(io.write_all(KEY_READY).await.is_ok());
                        assert!(Request::Sync.try_reply(&mut io, group::CATALOG_READY).await.is_ok());
                        client.wait_ready().await.map_err(Operation::from).expect("PostgreSQL ready");
                        let begin = Request::Sync.try_reply(&mut io, retire::BEGUN);
                        let (tx, sent) = Join::new(client.begin(), begin).await;
                        assert!(sent.is_ok());
                        (tx.map_err(Operation::from).expect("transaction"), io)
                    });
                    let (tx, mut io) = turn::TEST.try_run(runtime, exchange).expect("startup");
                    let token = tx.cancel_token().expect("backend key data");
                    let cancel = dope_fiber::fiber!('_ => async move {
                        Request::Sync.try_read(&mut io).await.expect("pending SELECT");
                        assert!(matches!(
                            client.command("SELECT 2").await,
                            Err(reply::Error::Driver(cartel_pg::Error::Backpressure { transactions, .. }))
                                if transactions.get() == 1
                        ));
                        assert!(turn::TEST.poll_once(token.cancel()).await.is_none());
                        let bytes = [16, 80_877_102, 0x1020_3040, 0x5060_7080].map(i32::to_be_bytes);
                        for _ in 0..2 {
                            let pair = Join::new(token.cancel(), token.cancel());
                            let ((first, second), side) = Join::new(pair, peer.accept()).await;
                            assert!(first.is_ok(), "reused cancel slot");
                            assert!(second.is_err_and(|error| matches!(
                                error.kind(),
                                Kind::Capacity { target, slots }
                                    if target == token.target() && slots.get() == 1
                            )));
                            let mut side = side.ok().expect("cancel socket");
                            let mut expected = bytes.as_flattened();
                            while let Some(chunk) = side.read().await.ok().expect("cancel EOF") {
                                expected = expected.strip_prefix(chunk.as_ref())
                                    .expect("cancel packet");
                            }
                            assert!(expected.is_empty());
                        }
                        assert!(io.write_all(CANCELLED).await.is_ok());
                        io
                    });
                    let query = Client::from(&tx).command("SELECT 1");
                    let (reply, mut io) = turn::TEST
                        .try_run(runtime, Join::new(query, cancel))
                        .expect("Unix cancellation");
                    assert!(reply.is_err_and(|error| error.as_server()
                        .is_some_and(|server| server.primary().code.as_str() == "57014")));
                    Request::try_exchange(runtime, &mut io, tx.rollback(), retire::ROLLED_BACK).expect("rollback");
                    let batch = MixedRow::all_rows_each(client, &[()]);
                    let sent = Request::Sync.try_read(&mut io);
                    assert!(matches!(
                        turn::TEST.try_run(runtime, Race::new(batch, sent)),
                        Ok(Either::Right(Ok(())))
                    ));
                    let late = dope_fiber::fiber!('_ => async move {
                        Request::Sync.try_read(&mut io).await.expect("replacement submitted");
                        assert!(io.write_all(&SELECT_ONE_IDLE).await.is_ok());
                        assert!(io.write_all(group::MIXED_ROW_AND_NOTIFY).await.is_ok());
                        assert!(turn::TEST.poll_once(peer.accept()).await.is_none());
                        io
                    });
                    let query = MixedRow::all_rows(client);
                    let (rows, _io) = turn::TEST
                        .try_run(runtime, Join::new(query, late))
                        .expect("late batch reply");
                    let rows = rows.map_err(Operation::from).expect("session reused");
                    assert_eq!(rows.iter().next().expect("row").expect("decode").low, 7);
                    Ok(())
                })
                .map_err(Run)
        },
    )
}
