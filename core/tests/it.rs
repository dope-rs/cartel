use dope_test::harness::Executor;
use std::num::NonZero;

use cartel_core::{
    Bytes,
    frame::{Policy, Sensitivity},
    queue,
    reply::{
        layout, recv,
        store::{Arena, LaneIndex},
        usage,
    },
};
use dope::{
    core::driver::{
        Local,
        schedule::{self, app::Work},
        settings,
    },
    manifold::network::conn::egress::{Cleared, NonEmpty, reserve::error::Capacity},
    net::link::egress::{Admission, Credit, Rejection, data, lane::Lane},
};
use dope_fiber::task::wait;
use o3::{
    base::cell::region,
    buffer::{
        pool::{Pool, borrowed::Source},
        storage::inline,
        write::{Commit, Sink as _, SpareExt as _},
    },
    depot::queue::pool::{Plan, fair::Lanes},
    mem::Rejected,
};

#[test]
fn completed_frames() {
    let pool = Pool::try_new(1, 8).expect("the frame pool must allocate");
    let source = Source::<0>::try_new(&pool, pool.capacity().get() as usize, 0).expect("slot");
    source.acquire().expect("slot").as_mut_slice().fill(b'.');
    let cause = Admission::Busy {
        lane: Lane::at(NonZero::<u32>::MIN),
        requested: Credit::fixed::<1, 8>(),
    };
    let sync = b"S\0\0\0\x04...";
    for (kind, bytes, cleared) in [
        (Sensitivity::Plain, &sync[..5], sync),
        (Sensitivity::Secret, b"secret", b"\0\0\0\0\0\0.."),
    ] {
        let span = pool.acquire().expect("the frame pool has one slot");
        let mut frame = data::Frame::new(span, kind.policy());
        let mut out = frame.item_mut().spare();
        out.write_slice(bytes).expect("the frame fits");
        Commit::commit(out);
        let load = NonEmpty::try_new(frame)
            .map_err(Rejected::discard)
            .expect("nonempty initialized frame");
        assert_eq!(load.as_inner().as_ref(), bytes);
        assert_eq!(pool.available(), 0);
        let charge = load.charge();
        let error = Policy::discard(Capacity { load, cause });
        assert_eq!(error, Rejection::Capacity { charge, cause });
        assert_eq!(pool.available(), 1);
        let returned = source.acquire().expect("released slot");
        assert_eq!(returned.as_slice(), cleared);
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

fn paired_lane<'d, const INDEX: u32, P, N, const LEN: usize>(
    driver: &mut Local<'d>,
    work: Work<'_, 'd>,
    ready: &wait::Notifier<'d>,
    seed: region::Seed<'d, P, N>,
    slots: usize,
    bytes: &[u8; LEN],
) {
    let index = LaneIndex::new::<INDEX>();
    let n = index.get() + 1;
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
    let (token, issue) = driver.regions_mut();
    let arena = Arena::<(), usage::Usage, (), (), false, 1, P>::try_new(layout, issue, seed)
        .expect("replies");
    let lanes = Lanes::try_new(plan, token).expect("requests");
    let requests = arena.requests(lanes).expect("matching lane extent");
    let key = arena.try_key(index).expect("reply lane");
    let binding = requests.binding(key);
    let lane = queue::Lane::from(binding);
    let reply = arena.lane(key);
    let slot = lane.reserve().expect("request slot");
    let response = reply
        .try_register(token, issue, [recv::Accepted::Unit], ((), None))
        .expect("reply slot");
    slot.push(token, NonEmpty::from_array(bytes));
    if n == 2 {
        let key = arena.try_key(LaneIndex::ZERO).expect("first lane");
        let first = queue::Lane::from(requests.binding(key));
        assert!(first.is_empty(token));
        let slot = first.reserve().expect("dedicated");
        slot.push(token, NonEmpty::from_array(&[1; 10]));
        let shared = first.reserve().expect("shared");
        shared.push(token, NonEmpty::from_array(&[2; 20]));
        assert_eq!(first.weight(token), 30);
    }
    assert_eq!(lane.weight(token), LEN);
    let frame = binding.view(token).front().expect("frame");
    assert_eq!(frame.as_inner().as_ref(), bytes);
    assert_eq!(lane.clear(work, token, ready), Cleared::Done);
    if n == 1 {
        let slot = lane.reserve().expect("request slot");
        let full = reply.try_register(token, issue, [recv::Accepted::Unit], ((), None));
        drop(slot);
        assert!(matches!(
            full,
            Err(recv::attach::Error::Full { len, capacity })
                if len.get() == 1 && capacity.get() == 1
        ));
        assert_eq!(reply.depth(token).get(), 1);
        drop(lane.reserve().expect("request credit returned"));
    }
    assert!(lane.is_empty(token));
    assert_eq!(lane.weight(token), 0);
    response.retire();
}

#[test]
fn queue_domain() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), seed| {
            let (_, life, control) = core.split();
            let driver = life.context();
            let ready = wait::Notifier::new(driver.driver_ref(), wait::Capacity::new(1));
            let (single, pair) = seed.split();
            let work = control.begin().turn().app();
            paired_lane::<0, _, _, _>(driver, work, &ready, single, 1, &[11; 7]);
            paired_lane::<1, _, _, _>(driver, work, &ready, pair, 3, &[5; 50]);

            let token = driver.region_token();
            let plan = Plan::fair(schedule::LIMIT + 1, 1).expect("queue layout");
            let arena = Lanes::<_, usize>::try_new(plan, token).expect("queue storage");
            let binding = arena.bind(0).expect("request lane");
            let lane = queue::Lane::from(binding);
            for (extra, expected) in [(0, Cleared::Done), (1, Cleared::Retry)] {
                let work = control.begin().turn().app();
                let budget = work.remaining();
                if extra == 0 {
                    assert_eq!(lane.clear(work, token, &ready), Cleared::Done);
                    assert_eq!(work.remaining(), budget);
                }
                for value in 0..budget + extra {
                    let value =
                        inline::Bytes::<{ size_of::<usize>() }, u16>::from(value.to_ne_bytes());
                    let value = NonEmpty::try_new(value).expect("nonempty inline value");
                    lane.reserve().expect("queue entry").push(token, value);
                }
                assert_eq!(lane.clear(work, token, &ready), expected);
                assert_eq!(work.remaining(), 0);
                if extra == 1 {
                    assert!(!lane.is_empty(token));
                    let last = binding.view(token).front().expect("retained frame");
                    assert_eq!(last.as_inner().as_ref(), budget.to_ne_bytes());
                    assert_eq!(lane.weight(token), size_of::<usize>());
                    let next = control.begin().turn().app();
                    assert_eq!(lane.clear(next, token, &ready), Cleared::Done);
                }
                assert!(lane.is_empty(token));
                assert_eq!(lane.weight(token), 0);
            }
        })
        .expect("native runtime");
}
