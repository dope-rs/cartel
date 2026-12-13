use cartel_redis::client::ops::Hashes;
use common::{command::list::*, topology::Prepared};
use dope_fiber::session::Drive as _;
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
            let pairs = Prepared::ok(runtime.drive((), redis.hgetall(b"hash")).expect("HGETALL"));
            let (rejected, origin) = Tracker::no_alloc(|| {
                let mut scan = pairs.scan_values();
                let row = scan.try_step().expect("spans").expect("first pair");
                let mut pending = row.remember(6_u32);
                let row = pending.try_next().expect("spans").expect("second pair");
                let [field, value] = row.values();
                assert_eq!((field, value), (b"b".as_slice(), b"2".as_slice()));
                let origin = (field.as_ptr(), value.as_ptr());
                row.select(7);
                let Ok(Err(rejected)) = scan.try_finish() else {
                    panic!("rejected pair")
                };
                (rejected, origin)
            });
            assert_eq!(rejected.index(), 1);
            assert_eq!(*rejected.error(), 7);
            let pairs = Prepared::ok(runtime.drive((), redis.hgetall(b"hash")).expect("reuse"));
            Tracker::no_alloc(|| {
                assert_eq!(pairs.iter().next(), Some([&b"x"[..], &b"3"[..]]));
                let (field, value) = rejected.values();
                assert_eq!((field, value), (&b"b"[..], &b"2"[..]));
                assert_eq!((field.as_ptr(), value.as_ptr()), origin);
                let mut scan = pairs.scan_values::<()>();
                while let Some(row) = scan.try_step().expect("spans") {
                    let [_, value] = row.values();
                    assert!(
                        row.try_advance(str::from_utf8(value).expect("value"))
                            .is_ok()
                    );
                }
                let Ok(Ok(text)) = scan.try_finish() else {
                    panic!("validated pairs")
                };
                assert_eq!(text.len(), 2);
                assert_eq!(text.iter().next(), Some((&b"x"[..], "3")));
            });
        },
    )
    .expect("Redis peer");
}
