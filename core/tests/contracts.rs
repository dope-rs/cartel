use dope_test::{harness::Executor, reclaim};

use std::mem;

use cartel_core::{
    Bytes,
    frame::Sensitivity,
    queue,
    reply::{
        layout, recv,
        store::{Arena, LaneIndex},
        usage,
    },
};
use dope::{
    core::driver::settings,
    manifold::network::conn::egress::{self, NonEmpty},
    net::link::egress::data,
};
use dope_fiber::task::wait;
use o3::{
    base::cell::{brand, region},
    buffer::{
        self, pool,
        pool::state::Initialized,
        storage::inline,
        write::{Commit, Sink as _, SpareExt as _},
    },
    depot::queue::pool::{Plan, fair::Lanes},
    mem::Rejected,
};

#[test]
fn completed_frames() {
    let pool = pool::Pool::<Initialized>::try_new(1, 8).expect("the frame pool must allocate");
    for (kind, bytes, cleared) in [
        (
            Sensitivity::Plain,
            b"S\0\0\0\x04".as_slice(),
            b"S\0\0\0\x04".as_slice(),
        ),
        (Sensitivity::Secret, b"secret".as_slice(), &[0; 6]),
    ] {
        {
            let span = pool.acquire().expect("the frame pool has one slot");
            let mut frame = data::Frame::new(span, kind.policy::<Initialized>());
            let mut out = frame.item_mut().spare();
            out.write_slice(bytes).expect("the frame fits");
            Commit::commit(out);
            let frame = NonEmpty::try_new(frame)
                .map_err(Rejected::discard)
                .expect("nonempty initialized frame");
            assert_eq!(frame.as_inner().as_ref(), bytes);
            assert_eq!(pool.available(), 0);
        }
        assert_eq!(pool.available(), 1);
        let mut returned = pool.acquire().expect("released slot");
        let mut output = buffer::raw::Output::from(&mut returned);
        assert_eq!(&output.as_mut_slice()[..bytes.len()], cleared);
    }
}

#[test]
fn reply_projection() {
    let source = Bytes::new(b"abcd".as_slice().into(), None);
    let field = source.try_project(1..3).expect("share").expect("field");
    assert!(field.try_project(0..3).expect("invalid field").is_none());
    let empty = field.try_project(2..2).expect("share").expect("end");
    assert!(empty.is_empty());
    let tail = field.project(1..2).expect("narrow");
    assert!(std::ptr::eq(tail.as_ref(), &source[2..3]));
    assert!(source.project(4..4).expect("end").is_empty());
    assert!(tail.project(1..2).is_none());
}

#[test]
fn queue_domain() {
    let small = &[11; 7];
    let large = &[5; 50];
    for (n, slots, index, frame, bytes) in [
        (
            1,
            1,
            LaneIndex::ZERO,
            NonEmpty::from_array(small),
            small.as_slice(),
        ),
        (
            2,
            3,
            LaneIndex::new::<1>(),
            NonEmpty::from_array(large),
            large.as_slice(),
        ),
    ] {
        let plan = Plan::fair(slots, n).expect("queue layout");
        let capacity = layout::Capacity::new(
            layout::Lanes::new(n),
            layout::Entries::new(n),
            layout::Data::new(n),
            usage::Bytes::new(n),
            n,
        );
        let limit = layout::Limit::new(layout::Data::new(1), usage::Bytes::new(1), 1);
        let layout = layout::Layout::new(capacity, limit).expect("reply layout");
        region::Seed::scope(&mut (), |seed, ()| {
            let (seed, lanes) = seed.split();
            let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
            let arena = Arena::<(), usage::Usage>::try_new(layout, &issue, lanes).expect("replies");
            let lanes = Lanes::try_new(plan, &token).expect("requests");
            let requests = arena.requests(lanes).expect("matching lane extent");
            let key = arena.try_key(index).expect("reply lane");
            let lane = queue::Lane::from(requests.binding(key));
            let reply = arena.lane(key);
            let (token, issue) = (&mut token, &mut issue);
            let slot = lane.reserve().expect("request slot");
            let response = reply
                .try_register(token, issue, [recv::Accepted::Unit], ((), None))
                .expect("reply slot");
            slot.push(token, frame);
            if n == 2 {
                let key = arena.try_key(LaneIndex::ZERO).expect("first lane");
                let first = queue::Lane::from(requests.binding(key));
                assert!(first.is_empty(token));
                for item in [
                    NonEmpty::from_array(&[1; 10]),
                    NonEmpty::from_array(&[2; 20]),
                ] {
                    first
                        .reserve()
                        .expect("dedicated or shared")
                        .push(token, item);
                }
                assert_eq!(first.weight(token), 30);
            }
            assert_eq!(lane.weight(token), bytes.len());
            assert_eq!(
                lane.pop_front(token).expect("frame").as_inner().as_ref(),
                bytes
            );
            if n == 1 {
                let slot = lane.reserve().expect("request slot");
                let full = reply.try_register(token, issue, [recv::Accepted::Unit], ((), None));
                drop(slot);
                assert!(matches!(
                    full,
                    Err(recv::attach::Error::Full { len, capacity })
                        if len.get() == 1 && capacity.get() == 1
                ));
                assert!(lane.is_empty(token));
                assert_eq!(lane.weight(token), 0);
                assert_eq!(reply.depth(token).get(), 1);
                drop(lane.reserve().expect("request credit returned"));
            }
            response.retire();
        });
    }
}

#[test]
fn clear_budget() {
    let mut reports = reclaim::Events(Vec::new());
    Executor((), settings::Config::default())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, life, control) = core.split();
            let context = life.context();
            let ready = wait::Notifier::new(context.driver_ref(), wait::Capacity::new(1));
            for (extra, expected) in [(0, egress::Cleared::Done), (1, egress::Cleared::Retry)] {
                let turn = control.begin();
                let work = turn.turn().app();
                let budget = work.remaining();
                let token = context.region_token();
                let plan = Plan::fair(budget + extra, 1).expect("queue layout");
                let arena = Lanes::<_, ()>::try_new(plan, token).expect("queue storage");
                let lane = queue::Lane::from(arena.bind(0).expect("request lane"));
                if extra == 0 {
                    assert!(lane.clear(work, token, &ready) == egress::Cleared::Done);
                    assert_eq!(work.remaining(), budget);
                }
                for value in 0..budget + extra {
                    let value = inline::Bytes::<{ mem::size_of::<usize>() }, u16>::from(
                        value.to_ne_bytes(),
                    );
                    let value = NonEmpty::try_new(value).expect("nonempty inline value");
                    lane.reserve().expect("queue entry").push(token, value);
                }
                assert!(lane.clear(work, token, &ready) == expected);
                assert_eq!(
                    lane.pop_front(token)
                        .as_ref()
                        .map(|f| f.as_inner().as_ref()),
                    (extra == 1).then_some(budget.to_ne_bytes().as_slice())
                );
                assert!(lane.is_empty(token));
            }
        })
        .expect("native runtime");
    reports.assert_empty();
}
