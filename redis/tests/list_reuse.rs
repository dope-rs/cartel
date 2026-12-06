use std::{mem::MaybeUninit, ops::ControlFlow, time::Duration};

use common::{command::list::*, session::held::Socket as _, topology};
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
                socket
                    .exchange(&mut [0; ENTRIES.len()], ENTRIES, reply)
                    .expect("HGETALL");
            }
        },
        |server| {
            let address = server.addr();
            {
                let reports = topology::Prepared::try_commands(2, address)
                    .expect("Redis topology")
                    .run(|runtime| {
                        let redis = runtime.root_client();

                        assert!(
                            matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))),
                            "connection"
                        );
                        let pairs = runtime.drive(redis.hgetall(b"hash"));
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
                        let pairs = runtime.drive(redis.hgetall(b"hash"));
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
                    });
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
            for (request, reply) in [(MEMBERS, ARRAY), (ENTRIES, REPLIES[0])] {
                socket
                    .exchange(&mut [0; ENTRIES.len()], request, reply)
                    .expect("Redis command");
            }
        },
        |server| {
            let reports = topology::Prepared::try_commands(1, server.addr())
                .expect("Redis topology")
                .run(|runtime| {
                    let redis = runtime.root_client();
                    assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                    let values = runtime
                        .drive(redis.smembers(b"set"))
                        .expect("array operation")
                        .ok()
                        .expect("array reply");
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
                    assert!(matches!(runtime.drive(redis.hgetall(b"hash")), Ok(Ok(_))));
                });
            reports.events().expect("valid reclaim observations");
            server.finish().expect("Redis peer completion");
        },
    )
    .expect("Redis peer");
}
