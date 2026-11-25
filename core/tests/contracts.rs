mod common;

use std::{cell};

use cartel_core::{
    frame::{Buffer, Sensitivity},
    queue, reply,
    reply::{layout, recv, usage},
};
use common::{Input, Pending, frame};
use dope::{
    core::driver::{ settings},
    manifold::network::connection::egress,
};
use dope_fiber::wait;
use dope_test::scope::Driver;
use o3::{base::cell::region, buffer::{pool, write::Sink as _}, depot::queue::pool::fair};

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
            assert!(out.write_slice(&[0; 8]).is_err());
            out.commit();
            let frame = egress::NonEmpty::try_new(frame).expect("nonempty initialized frame");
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
    let requests = (fair::Plan::new(1, 1)).expect("required fixture outcome");
    let replies = (layout::Layout::single(
        layout::Entries::new(1),
        layout::Limit::new(
            layout::Data::new(1),
            usage::Bytes::new(1),
            usage::Values::new(1),
        ),
    ))
    .expect("topology fixture completed");
    region::Token::scope(|mut token| {
        let requests = (queue::Arena::try_new(requests, &token)).expect("required fixture outcome");
        let result = reply::Arena::try_with(replies, token.proof(), |replies| {
            let arena = requests
                .try_bind(replies.domain())
                .expect("matching lane extent");
            let replies =
                (replies.try_lane(reply::LaneIndex::ZERO)).expect("topology fixture completed");
            let requests = arena.lane_for(replies);
            let token = &mut token;
            let mut first = recv::Response::<_, Pending>::new();
            let built = cell::Cell::new(false);
            assert!(
                arena
                    .try_publish(replies, token, &mut first, (), Input(&[11; 7], &built))
                    .is_ok()
            );
            assert!(built.replace(false));
            assert_eq!(replies.depth(token).get(), 1);
            assert_eq!(requests.weight(token), 7);
            assert_eq!(
                requests.pop_front(token).map(egress::NonEmpty::into_inner),
                Some([11; 7].as_slice())
            );
            assert_eq!(requests.weight(token), 0);

            let mut second = recv::Response::<_, Pending>::new();
            let full = arena.try_publish(replies, token, &mut second, (), Input(&[23; 19], &built));
            assert!(
                matches!(full, Err((queue::Failure::Reply(recv::attach::Error::Full {
            len,
            capacity,
        }), Input(bytes, _))) if len.get() == 1 && capacity.get() == 1 && bytes == [23; 19])
            );
            assert!(!built.get());
            assert!(requests.is_empty(token));
            assert_eq!(requests.weight(token), 0);
            assert_eq!(replies.depth(token).get(), 1);

            requests
                .reserve()
                .expect("queue slot")
                .push(token, frame(&[29; 3]));
            let full = arena.try_publish(replies, token, &mut second, (), Input(&[37; 31], &built));
            assert!(matches!(
                full,
                Err((queue::Failure::Queue(o3::mem::credit::fair::Cause::Exhausted {
                    required: 1, available: 0, ..
                }), Input(bytes, _))) if bytes == [37; 31]
            ));
            assert!(!built.get());
            assert_eq!(requests.weight(token), 3);
            assert_eq!(
                requests.pop_front(token).map(egress::NonEmpty::into_inner),
                Some([29; 3].as_slice())
            );
            assert_eq!(requests.weight(token), 0);
            assert_eq!(replies.depth(token).get(), 1);
        });
        result.expect("reply arena allocation");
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
            usage::Values::new(2),
        ),
        layout::Limit::new(
            layout::Data::new(1),
            usage::Bytes::new(1),
            usage::Values::new(1),
        ),
    )
    .expect("reply layout");
    region::Token::scope(|mut token| {
        reply::Arena::<()>::try_with(replies, token.proof(), |replies| {
            let config = fair::Plan::new(1, 1).expect("queue layout");
            let mismatch = queue::Arena::<(), ()>::try_new(config, &token)
                .expect("queue storage")
                .try_bind(replies.domain())
                .err()
                .expect("different lane extent");
            assert_eq!((mismatch.expected.get(), mismatch.actual), (2, 1));

            let config = fair::Plan::new(2, 2).expect("queue layout");
            let requests = queue::Arena::<_, ()>::try_new(config, &token)
                .expect("queue storage")
                .try_bind(replies.domain())
                .expect("matching lane extent");
            let first = requests.lane_for(
                replies
                    .try_lane(reply::LaneIndex::ZERO)
                    .expect("first lane"),
            );
            let reply = replies
                .try_lane(reply::LaneIndex::new::<1>())
                .expect("second lane");
            let second = requests.lane_for(reply);
            let mut response = recv::Response::<_, Pending>::new();
            assert!(
                requests
                    .try_publish(reply, &mut token, &mut response, (), 7)
                    .is_ok()
            );
            assert!(first.is_empty(&token));
            assert_eq!(second.pop_front(&mut token), Some(7));
        })
        .expect("reply storage");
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
    Driver::new(settings::Config::default()).with_scope(
        |scope| {
            let (_, mut context, mut control) = scope.split();
            let available = wait::Notifier::new(context.driver_ref(), wait::Capacity::new(1));
            for (extra, expected) in [(0, egress::Cleared::Done), (1, egress::Cleared::Retry)] {
                let turn = control.begin();
                let work = turn.turn().app();
                let budget = work.remaining();
                let token = context.region_token();
                let plan = fair::Plan::new(budget + extra, 1).expect("queue layout");
                let arena = queue::Arena::<_, ()>::try_new(plan, token).expect("queue storage");
                let lane = arena.lane(0).expect("queue lane");
                for value in 0..budget + extra {
                    lane.reserve().expect("queue entry").push(token, value);
                }
                assert!(lane.clear(work, token, &available) == expected);
                assert_eq!(lane.pop_front(token), (extra == 1).then_some(budget));
                assert!(lane.is_empty(token));
            }
        },
        |event| panic!("unexpected reclamation: {event:?}"),
        |result| {
            result
                .as_ref()
                .map_err(dope_test::scope::Error::cause)
                .expect("driver lifecycle");
        },
    );
}

#[test]
fn deadline_expires_at_clock_limit() {
    use cartel_core::deadline::{self, Source, Start as _};
    use dope::core::driver::{route, schedule::clock};
    use dope_fiber::context::Context;
    use o3::base::time::Positive;
    use std::{task::Poll, time::Duration};

    Driver::new(settings::Config::default()).with_scope(
        |scope| {
            let (_, driver, mut control) = scope.split();
            let site = driver.driver_ref();
            let target = site
                .targets::<route::KeyTag<0>>()
                .bind(route::indices::SlotIndex::ZERO, route::Epoch::INITIAL);
            let ready = site
                .ready()
                .make_slot(target.dispatch())
                .expect("ready slot");
            let source = Source::new(site.timer(), Positive::from_nanos::<1>());
            let alarm = source.reserve().expect("deadline slot");
            let last = site.clock().now().clamp_add(Duration::MAX).into_raw();
            let turn = control.begin_at(clock::Sample::new(last));
            Context::with_target(ready.target(), turn.turn().app(), driver, |context| {
                assert_eq!(
                    deadline::poll(&alarm, Some(&source.window), context),
                    Poll::Ready(())
                );
            });
        },
        |event| panic!("unexpected reclamation: {event:?}"),
        |result| {
            result
                .as_ref()
                .map_err(dope_test::scope::Error::cause)
                .expect("driver lifecycle");
        },
    );
}
