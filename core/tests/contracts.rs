use dope::core::driver::route::indices::SlotIndex;
use dope_test::reclaim;
use o3::base::num::Epoch;
mod common;
use dope::core::executor::Build as _;

use std::mem;

use cartel_core::{
    frame::{Buffer, Sensitivity},
    queue, reply,
    reply::{layout, recv, usage},
};
use common::frame;
use dope::core::executor::task::wait;
use dope::{core::driver::settings, manifold::network::conn::egress};
use o3::{
    base::cell::region,
    buffer::{
        pool,
        storage::inline,
        write::{Commit, Sink as _},
    },
    depot::queue::pool::fair,
};

#[test]
fn decimal_suffix() {
    for (value, expected) in [(0, b"0".as_slice()), (u64::MAX, b"18446744073709551615")] {
        let mut buffer = [0; 20];
        let digits = cartel_core::raw::write_digits(&mut buffer, value);
        assert_eq!(digits, expected);
    }
}

#[test]
fn completed_frames() {
    for (kind, bytes, cleared) in [
        (
            Sensitivity::Plain,
            b"S\0\0\0\x04".as_slice(),
            b"S\0\0\0\x04".as_slice(),
        ),
        (Sensitivity::Secret, b"secret".as_slice(), &[0; 6]),
    ] {
        let pool = (pool::Pool::try_new(1, 8)).expect("the frame pool must allocate");
        let origin;
        {
            let span = (pool.acquire()).expect("the frame pool has one slot");
            origin = span.as_ref().as_ptr();
            let mut frame = Buffer::new(span, kind);
            let mut out = frame.spare();
            out.write_slice(bytes).expect("the frame fits");
            Commit::commit(out);
            let frame = match egress::NonEmpty::try_new(frame) {
                Ok(frame) => frame,
                Err(rejected) => panic!("nonempty initialized frame: {:?}", rejected.error()),
            };
            assert_eq!(frame.as_inner().as_ref(), bytes);
            assert_eq!(pool.available(), 0);
        }
        assert_eq!(pool.available(), 1);
        // SAFETY: The pool retains the slot; the completed frame initialized exactly bytes.len() bytes.
        assert_eq!(
            unsafe { std::slice::from_raw_parts(origin, bytes.len()) },
            cleared
        );
    }
}

#[test]
fn restores_input_credit() {
    let requests = fair::Plan::new(1, 1).expect("required fixture outcome");
    let replies = layout::Layout::single(
        layout::Entries::new(1),
        layout::Limit::new(layout::Data::new(1), usage::Bytes::new(1), 1),
    )
    .expect("topology fixture completed");
    region::Token::scope(|mut token| {
        let requests = queue::Arena::try_new(requests, &token).expect("request storage");
        let replies = reply::raw::Storage::<(), usage::Usage>::try_new(replies, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let arena = requests
            .try_bind(replies.capacity())
            .expect("matching lane extent");
        let requests = arena.lane(0).expect("request lane");
        let replies = replies
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let token = &mut token;
        let slot = requests.reserve().expect("request slot");
        let first = reply::raw::Receiver::try_new(replies, token, [recv::Accepted::Unit], ())
            .expect("reply slot");
        slot.push(token, frame(&[11; 7]));
        assert_eq!(replies.depth(token).get(), 1);
        assert_eq!(requests.weight(token), 7);
        assert_eq!(
            requests.pop_front(token).map(egress::NonEmpty::into_inner),
            Some([11; 7].as_slice())
        );
        assert_eq!(requests.weight(token), 0);

        let slot = requests.reserve().expect("request slot");
        let full = reply::raw::Receiver::try_new(replies, token, [recv::Accepted::Unit], ());
        drop(slot);
        assert!(matches!(
            full,
            Err(recv::attach::Error::Full { len, capacity })
                if len.get() == 1 && capacity.get() == 1
        ));
        assert!(requests.is_empty(token));
        assert_eq!(requests.weight(token), 0);
        assert_eq!(replies.depth(token).get(), 1);

        requests
            .reserve()
            .expect("queue slot")
            .push(token, frame(&[29; 3]));
        assert!(matches!(
            requests.reserve(),
            Err(o3::mem::credit::fair::Cause::Exhausted {
                required: 1,
                available: 0,
                ..
            })
        ));
        assert_eq!(requests.weight(token), 3);
        assert_eq!(
            requests.pop_front(token).map(egress::NonEmpty::into_inner),
            Some([29; 3].as_slice())
        );
        assert_eq!(requests.weight(token), 0);
        assert_eq!(replies.depth(token).get(), 1);
        first.retire();
    });
}

#[test]
fn queue_domain() {
    let replies = layout::Layout::new(
        layout::Capacity::new(
            layout::Lanes::new(2),
            layout::Entries::new(2),
            layout::Data::new(2),
            usage::Bytes::new(2),
            2,
        ),
        layout::Limit::new(layout::Data::new(1), usage::Bytes::new(1), 1),
    )
    .expect("reply layout");
    region::Token::scope(|mut token| {
        let replies = reply::raw::Storage::<(), usage::Usage>::try_new(replies, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let config = fair::Plan::new(1, 1).expect("queue layout");
        let mismatch = queue::Arena::<(), ()>::try_new(config, &token)
            .expect("queue storage")
            .try_bind(replies.capacity())
            .err()
            .expect("different lane extent");
        assert_eq!((mismatch.expected.get(), mismatch.actual), (2, 1));

        let config = fair::Plan::new(2, 2).expect("queue layout");
        let requests = queue::Arena::<_, ()>::try_new(config, &token)
            .expect("queue storage")
            .try_bind(replies.capacity())
            .expect("matching lane extent");
        let first = requests.lane(0).expect("first request lane");
        let reply = replies
            .try_lane(reply::raw::LaneIndex::new::<1>())
            .expect("second reply lane");
        let second = requests
            .lane(reply.index().get())
            .expect("second request lane");
        let slot = second.reserve().expect("request slot");
        let response = reply::raw::Receiver::try_new(reply, &mut token, [recv::Accepted::Unit], ())
            .expect("reply slot");
        slot.push(&mut token, frame(&[7]));
        assert!(first.is_empty(&token));
        assert_eq!(
            second
                .pop_front(&mut token)
                .map(egress::NonEmpty::into_inner),
            Some([7].as_slice())
        );
        response.retire();
    });
}

#[test]
fn lane_weights() {
    region::Token::scope(|mut token| {
        let config = (fair::Plan::new(3, 2)).expect("three slots must fit two lanes");
        let arena = (queue::Arena::try_new(config, &token)).expect("the queue must allocate");
        let left = arena.lane(0).expect("left lane");
        let right = arena.lane(1).expect("right lane");
        left.reserve()
            .expect("left slot")
            .push(&mut token, frame(&[1; 10]));
        left.reserve()
            .expect("shared slot")
            .push(&mut token, frame(&[2; 20]));
        right
            .reserve()
            .expect("right slot")
            .push(&mut token, frame(&[5; 50]));
        assert_eq!(left.weight(&token), 30);
        assert_eq!(right.weight(&token), 50);
    });
}

#[test]
fn clear_budget() {
    let mut reports = reclaim::Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (_, life, control) = core.split();
            let context = life.context();
            let ready = wait::Notifier::new(context.driver_ref(), wait::Capacity::new(1));
            for (extra, expected) in [(0, egress::Cleared::Done), (1, egress::Cleared::Retry)] {
                let turn = control.begin();
                let work = turn.turn().app();
                let budget = work.remaining();
                let token = context.region_token();
                let plan = fair::Plan::new(budget + extra, 1).expect("queue layout");
                let arena = queue::Arena::<_, ()>::try_new(plan, token).expect("queue storage");
                let lane = arena.lane(0).expect("queue lane");
                for value in 0..budget + extra {
                    let value = inline::Bytes::<{ mem::size_of::<usize>() }, u16>::from(
                        value.to_ne_bytes(),
                    );
                    let value = egress::NonEmpty::try_new(value).expect("nonempty inline value");
                    lane.reserve().expect("queue entry").push(token, value);
                }
                assert!(lane.clear(work, token, &ready) == expected);
                assert_eq!(
                    lane.pop_front(token).map(egress::NonEmpty::into_inner),
                    (extra == 1).then(|| inline::Bytes::<{ mem::size_of::<usize>() }, u16>::from(
                        budget.to_ne_bytes()
                    ))
                );
                assert!(lane.is_empty(token));
            }
        },
        |native| native.expect("native runtime"),
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn deadline_hits_limit() {
    use cartel_core::deadline::{self, Source, Start as _};
    use dope::core::driver::{route, schedule::clock};
    use dope::core::executor::task::context::Context;
    use o3::base::time::Positive;
    use std::{task::Poll, time::Duration};

    let mut reports = reclaim::Events(Vec::new());
    ().run(
        settings::Config::default(),
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (_, life, control) = core.split();
            let driver = life.context();
            let site = driver.driver_ref();
            let target = site
                .targets::<route::KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let ready = site
                .ready()
                .make_slot(target.dispatch())
                .expect("ready slot");
            let source = Source::new(site.timer(), Positive::from_nanos::<1>());
            let alarm = source.reserve().expect("deadline slot");
            let last = site.clock().now().clamp_add(Duration::MAX).into_raw();
            let turn = control.begin_at(clock::Sample::new(last));
            {
                let mut context = Context::new(ready.target(), turn.turn().app(), driver);
                assert_eq!(
                    deadline::poll(&alarm, Some(&source.window), &mut context),
                    Poll::Ready(())
                );
            }
        },
        |native| native.expect("native runtime"),
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
