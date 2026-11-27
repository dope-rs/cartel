use cartel_redis::value::list::Groups;
use std::{mem::MaybeUninit, ops::ControlFlow, time::Duration};

use common::{command::list::*, topology};
use dope_fiber::BlockOn as _;
use dope_test::{alloc::Tracker, harness::peer::TcpScript};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn pair_survives_reuse() {
    assert_eq!(REPLIES[0].len(), REPLIES[1].len());
    TcpScript::with(
        |socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            for reply in REPLIES {
                let mut request = [0; ENTRIES.len()];
                socket.read_exact(&mut request).expect("Redis request");
                assert_eq!(request, ENTRIES);
                socket.write_all(reply).expect("Redis response");
            }
        },
        |server| {
            let address = server.addr();
            {
                let reports = topology::run(
                    try_config(2).expect("list configuration"),
                    address,
                    |mut runtime| {
                        let redis = runtime.root_client();

                        assert!(
                            matches!(runtime.block_on(redis.wait_active()), Ok(Ok(()))),
                            "connection"
                        );
                        let pairs = runtime.block_on(
                            redis.command::<Groups<'_, '_, '_, 2>, _>(&[b"HGETALL", b"hash"]),
                        );
                        let pairs = pairs.expect("runtime").ok().expect("first reply");
                        let ((rejected, origin), counts) = Tracker::usage(|| {
                            let mut place = MaybeUninit::uninit();
                            let row = pairs
                                .first(&mut place)
                                .continue_value()
                                .expect("first pair");
                            let mut pending = row.remember(6_u32);
                            let row = pending.following().expect("second pair");
                            let [field, value] = row.values();
                            assert_eq!((field, value), (b"b".as_slice(), b"2".as_slice()));
                            let origin = (field.as_ptr(), value.as_ptr());
                            row.select(7);
                            (pending.reject(), origin)
                        });
                        assert_eq!(counts, (0, 0));
                        assert_eq!(rejected.index(), 1);
                        assert_eq!(*rejected.error(), 7);
                        let pairs = runtime.block_on(
                            redis.command::<Groups<'_, '_, '_, 2>, _>(&[b"HGETALL", b"hash"]),
                        );
                        let pairs = pairs
                            .expect("runtime")
                            .ok()
                            .expect("parser credits must have been released");
                        let ((), counts) = Tracker::usage(|| {
                            assert_eq!(pairs.iter().next(), Some([&b"x"[..], &b"3"[..]]));
                            let (field, value) = rejected.values();
                            assert_eq!((field, value), (&b"b"[..], &b"2"[..]));
                            assert_eq!((field.as_ptr(), value.as_ptr()), origin);
                        });
                        assert_eq!(counts, (0, 0));
                        let mut place = MaybeUninit::uninit();
                        let mut next = pairs.first(&mut place);
                        loop {
                            match next {
                                ControlFlow::Continue(row) => next = row.advance(),
                                ControlFlow::Break(owner) => {
                                    assert_eq!(owner.into_inner().len(), 2);
                                    break;
                                }
                            }
                        }
                    },
                );
                reports.events().expect("valid reclaim observations");
            };
            server.finish().expect("finish Redis peer");
        },
    )
    .expect("spawn Redis peer");
}

#[test]
fn drains_before_drop() {
    TcpScript::with(
        |socket| {
            socket
                .read_wait(Some(Duration::from_secs(1)))
                .expect("read timeout");
            for case in [List::Array, List::Pairs] {
                let mut request = [0; ENTRIES.len()];
                let request = &mut request[..case.request().len()];
                socket.read_exact(request).expect("Redis request");
                assert_eq!(request, case.request());
                socket.write_all(case.reply()).expect("Redis response");
            }
        },
        |server| {
            let reports = topology::run(
                try_config(1).expect("list configuration"),
                server.addr(),
                |mut runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.block_on(redis.wait_active()), Ok(Ok(()))));
                    let values = runtime
                        .block_on(redis.command::<Groups<'_, '_, '_, 1>, _>(&[b"SMEMBERS", b"set"]))
                        .expect("array operation")
                        .ok()
                        .expect("array reply");
                    let after = AfterDrain(|| {
                        assert!(matches!(
                            runtime.block_on(
                                redis.command::<Groups<'_, '_, '_, 2>, _>(&[b"HGETALL", b"hash",])
                            ),
                            Ok(Ok(_))
                        ));
                    });
                    let mut place = MaybeUninit::uninit();
                    let mut next = values.first(&mut place);
                    loop {
                        match next {
                            ControlFlow::Continue(row) => next = row.advance(),
                            ControlFlow::Break(owner) => {
                                drop(owner);
                                break;
                            }
                        }
                    }
                    drop(after);
                },
            );
            reports.events().expect("valid reclaim observations");
            server.finish().expect("Redis peer completion");
        },
    )
    .expect("Redis peer");
}
