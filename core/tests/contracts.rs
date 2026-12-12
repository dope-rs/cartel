use dope_test::{harness::Executor, reclaim};

use std::mem;

use cartel_core::{
    frame::{Buffer, Sensitivity},
    queue, reply,
    reply::{layout, raw::Receiver, recv, usage},
};
use dope::core::executor::task::wait;
use dope::{core::driver::settings, manifold::network::conn::egress};
use o3::{
    base::cell::{brand, region},
    buffer::{
        pool,
        storage::inline,
        write::{Commit, Sink as _},
    },
    depot::queue::pool::fair,
    mem::Rejected,
};

#[test]
fn completed_frames() {
    let pool = pool::Pool::try_new(1, 8).expect("the frame pool must allocate");
    for (kind, bytes, cleared) in [
        (
            Sensitivity::Plain,
            b"S\0\0\0\x04".as_slice(),
            b"S\0\0\0\x04".as_slice(),
        ),
        (Sensitivity::Secret, b"secret".as_slice(), &[0; 6]),
    ] {
        let origin;
        {
            let span = (pool.acquire()).expect("the frame pool has one slot");
            origin = span.as_ref().as_ptr();
            let mut frame = Buffer::new(span, kind);
            let mut out = frame.spare();
            out.write_slice(bytes).expect("the frame fits");
            Commit::commit(out);
            let frame = egress::NonEmpty::try_new(frame)
                .map_err(Rejected::discard)
                .expect("nonempty initialized frame");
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
    let replies = layout::Layout::new(
        layout::Capacity::new(
            layout::Lanes::new(1),
            layout::Entries::new(1),
            layout::Data::new(1),
            usage::Bytes::new(1),
            1,
        ),
        layout::Limit::new(layout::Data::new(1), usage::Bytes::new(1), 1),
    )
    .expect("topology fixture completed");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let requests = queue::Arena::try_new(requests, &token).expect("request storage");
        let replies = reply::raw::Storage::<(), usage::Usage>::try_new(replies, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let arena = requests
            .try_bind(replies.capacity())
            .expect("matching lane extent");
        let requests = unsafe { queue::raw::Lane::from_index(&arena, reply::raw::LaneIndex::ZERO) };
        let replies = replies
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let (token, issue) = (&mut token, &mut issue);
        let slot = requests.reserve().expect("request slot");
        let first = Receiver::try_new(replies, token, issue, [recv::Accepted::Unit], ())
            .expect("reply slot");
        slot.push(token, egress::NonEmpty::from_array(&[11; 7]));
        assert_eq!(requests.weight(token), 7);
        assert_eq!(
            requests
                .pop_front(token)
                .as_ref()
                .map(|f| f.as_inner().as_ref()),
            Some([11; 7].as_slice())
        );
        let slot = requests.reserve().expect("request slot");
        let full = Receiver::try_new(replies, token, issue, [recv::Accepted::Unit], ());
        drop(slot);
        assert!(matches!(
            full,
            Err(recv::attach::Error::Full { len, capacity })
                if len.get() == 1 && capacity.get() == 1
        ));
        assert!(requests.is_empty(token));
        assert_eq!(requests.weight(token), 0);
        assert_eq!(replies.depth(token).get(), 1);
        drop(requests.reserve().expect("request credit returned"));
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
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let replies = reply::raw::Storage::<(), usage::Usage>::try_new(replies, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let config = fair::Plan::new(1, 1).expect("queue layout");
        let mismatch = queue::Arena::<(), ()>::try_new(config, &token)
            .expect("queue storage")
            .try_bind(replies.capacity())
            .err().expect("different lane extent");
        assert_eq!((mismatch.expected.get(), mismatch.actual.get()), (2, 1));

        let config = fair::Plan::new(3, 2).expect("queue layout");
        let requests = queue::Arena::try_new(config, &token)
            .expect("queue storage")
            .try_bind(replies.capacity())
            .expect("matching lane extent");
        let first = unsafe { queue::raw::Lane::from_index(&requests, reply::raw::LaneIndex::ZERO) };
        let reply = replies
            .try_lane(reply::raw::LaneIndex::new::<1>())
            .expect("second reply lane");
        let second = unsafe { queue::raw::Lane::from_index(&requests, reply.index()) };
        let slot = second.reserve().expect("request slot");
        let response = Receiver::try_new(reply, &mut token, &mut issue, [recv::Accepted::Unit], ())
            .expect("reply slot");
        slot.push(&mut token, egress::NonEmpty::from_array(&[5; 50]));
        assert!(first.is_empty(&token));
        first
            .reserve()
            .expect("first lane slot")
            .push(&mut token, egress::NonEmpty::from_array(&[1; 10]));
        first
            .reserve()
            .expect("shared slot")
            .push(&mut token, egress::NonEmpty::from_array(&[2; 20]));
        assert_eq!((first.weight(&token), second.weight(&token)), (30, 50));
        assert_eq!(
            second
                .pop_front(&mut token)
                .as_ref()
                .map(|f| f.as_inner().as_ref()),
            Some([5; 50].as_slice())
        );
        response.retire();
    });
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
                let plan = fair::Plan::new(budget + extra, 1).expect("queue layout");
                let arena = queue::Arena::<_, ()>::try_new(plan, token).expect("queue storage");
                let lane =
                    unsafe { queue::raw::Lane::from_index(&arena, reply::raw::LaneIndex::ZERO) };
                if extra == 0 {
                    assert!(lane.clear(work, token, &ready) == egress::Cleared::Done);
                    assert_eq!(work.remaining(), budget);
                }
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
        })
        .expect("native runtime");
    reports.assert_empty();
}
