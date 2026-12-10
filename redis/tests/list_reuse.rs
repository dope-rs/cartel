use std::{mem::MaybeUninit, ops::ControlFlow};

use common::{command::list::*, topology::Prepared};
use dope_test::alloc::Tracker;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn pair_survives_reuse() {
    assert_eq!(REPLIES[0].len(), REPLIES[1].len());
    Prepared::replies(
        2,
        &REPLIES.map(|reply| (ENTRIES, reply)),
        |runtime, redis| {
            let pairs = runtime.drive((), redis.hgetall(b"hash"));
            let pairs = pairs.expect("runtime").expect("first reply");
            let (rejected, origin) = Tracker::no_alloc(|| {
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
            assert_eq!(rejected.index(), 1);
            assert_eq!(*rejected.error(), 7);
            let pairs = runtime.drive((), redis.hgetall(b"hash"));
            let pairs = pairs
                .expect("runtime")
                .expect("parser credits must have been released");
            Tracker::no_alloc(|| {
                assert_eq!(pairs.iter().next(), Some([&b"x"[..], &b"3"[..]]));
                let (field, value) = rejected.values();
                assert_eq!((field, value), (&b"b"[..], &b"2"[..]));
                assert_eq!((field.as_ptr(), value.as_ptr()), origin);
            });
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
    )
    .expect("Redis peer");
}

#[test]
fn drains_before_drop() {
    Prepared::replies(
        1,
        &[(MEMBERS, ARRAY), (ENTRIES, REPLIES[0])],
        |runtime, redis| {
            let values = runtime
                .drive((), redis.smembers(b"set"))
                .expect("array operation")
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
            assert!(matches!(
                runtime.drive((), redis.hgetall(b"hash")),
                Ok(Ok(_))
            ));
        },
    )
    .expect("Redis peer");
}
