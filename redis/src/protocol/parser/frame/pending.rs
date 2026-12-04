use crate::{
    Port,
    client::{self, ops::scripts::Invocation},
    port::{self, app::Root, routes::Access},
    protocol::{
        self,
        parser::{
            self,
            frame::{Array, Plan},
            nodes::Tag,
            storage,
        },
    },
    value,
};
use cartel_core::reply::{
    order::{self, Cutoff},
    usage,
};
use dope::{
    core::driver::{self, route},
    manifold::client::{
        close, conn,
        session::response::{self, work},
    },
};
use o3::buffer::{resident, storage::Shared};
use std::{mem::MaybeUninit, task::Poll};

unsafe fn take<'d>(
    frame: &mut MaybeUninit<Shared<resident::State<'d>>>,
    retained: bool,
) -> Shared<resident::State<'d>> {
    if retained {
        // SAFETY: only a nonempty retained extent initialized this field.
        unsafe { frame.assume_init_read() }
    } else {
        Shared::default()
    }
}

unsafe fn discard(
    storage: &storage::Storage<'_>,
    frame: &mut MaybeUninit<Shared<resident::State<'_>>>,
    tail: &mut Option<parser::Key<parser::Occupied>>,
    retained: bool,
) {
    if retained {
        // SAFETY: successful retention of a nonempty range initialized this field once.
        unsafe { frame.assume_init_drop() };
    }
    storage.tapes.release(tail.take());
}

pub struct Pending<'s, 'd> {
    pub(in crate::protocol::parser) root: parser::Node<()>,
    pub(in crate::protocol::parser) frame: MaybeUninit<Shared<resident::State<'d>>>,
    pub(in crate::protocol::parser) tail: Option<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) retained: bool,
    pub(in crate::protocol::parser) amount: usage::Counted,
    pub(in crate::protocol::parser) storage: &'s storage::Storage<'d>,
}

impl Drop for Pending<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: only completed retention installs Pending. Publication
        // consumes these same fields and ends the parent before another Drop.
        unsafe { discard(self.storage, &mut self.frame, &mut self.tail, self.retained) };
        if self.root.children().is_some() {
            self.storage.release();
        }
    }
}

impl<'s, 'd> Pending<'s, 'd> {
    pub(in crate::protocol::parser) unsafe fn publish<const ID: u8>(
        port: &Port<'s, 'd, ID>,
        root: parser::Node<()>,
        frame: &mut MaybeUninit<Shared<resident::State<'d>>>,
        tail: &mut Option<parser::Key<parser::Occupied>>,
        retained: bool,
        amount: usage::Counted,
        storage: &'s storage::Storage<'d>,
        token: conn::Id<'d, route::KeyTag<ID>>,
        state: &protocol::ConnState,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Poll<()> {
        use cartel_core::reply;
        let failure = 'publication: {
            let Some((conn, frontier)) = port.routes.bound(token) else {
                break 'publication client::Failure::UnexpectedResponse;
            };
            if frontier.is_some_and(|[first, _]| first.is_empty()) {
                break 'publication client::Failure::ResponseFront(order::Front::Empty);
            }
            let reps = port.lane(conn.connection());
            let region = driver.region_token();
            let mut selected = reply::raw::Push::new(reps, region);
            // SAFETY: both frontiers were observed from this Port's original arena.
            let last =
                unsafe { selected.is_cutoff(frontier.map_or(Cutoff::EMPTY, |[_, last]| last)) };
            match selected.input() {
                Ok(target) => {
                    let mut held = match target.reserve(amount) {
                        Ok(held) => held,
                        Err(usage::Acquire::Backpressure(_)) => return Poll::Pending,
                        Err(usage::Acquire::Capacity(cause)) => {
                            break 'publication client::Failure::ResponseCapacity(cause);
                        }
                    };
                    // SAFETY: both concrete callers lend the same completed fields
                    // and original Counted amount. No failure follows first write.
                    held.get_mut().write(match root.parts() {
                        (Tag::Nil, _) => value::Event::Nil,
                        (Tag::Ok, _) => value::Event::Ok,
                        (Tag::Integer, value) => value::Event::Integer(value),
                        (Tag::Status, _) => value::Event::Status(unsafe { take(frame, retained) }),
                        (Tag::Bulk, _) => value::Event::Bulk(unsafe { take(frame, retained) }),
                        (Tag::Error, _) => value::Event::Error(unsafe { take(frame, retained) }),
                        (Tag::Array, len) => value::Event::Array(Array {
                            frame: unsafe { take(frame, retained) },
                            nodes: storage::Tape {
                                pool: MaybeUninit::new(&storage.tapes),
                                tail: tail.take(),
                                len: amount.values().get() - 1,
                            },
                            len: len as u32,
                        }),
                    });
                    unsafe { held.assume_init() };
                }
                Err(order::Front::Detached) => {
                    unsafe { discard(storage, frame, tail, retained) };
                }
                Err(front) => break 'publication client::Failure::ResponseFront(front),
            }
            let depth = selected.complete();
            port.activity.wake_send();
            let shared = matches!(conn.publish(token, last), Some(Access::Shared));
            if shared
                && matches!(
                    port::publish(&conn, depth, port.request_lane(conn.connection()), region),
                    port::Link::Added
                )
            {
                port.activity.wake_lease();
            }
            return Poll::Ready(());
        };
        port.fail_reply(failure, token, state, close, driver);
        unsafe { discard(storage, frame, tail, retained) };
        Poll::Ready(())
    }
}

impl<'r, 's: 'r, 'd: 's, P, I, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    response::Resume<'d, Plan<I, EXPECTED, COUNT, &'r P>, protocol::ConnState, route::KeyTag<ID>>
    for Pending<'s, 'd>
where
    I: Invocation + Unpin + 'r,
    P: Root<'d, ID, Port = Port<'s, 'd, ID>> + 'r,
{
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Plan<I, EXPECTED, COUNT, &'r P>,
        state: &mut protocol::ConnState,
        id: conn::Id<'d, route::KeyTag<ID>>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        if work.admit().is_pending() {
            return;
        }
        let port = app.root.port();
        let record = pending.get_mut();
        let root = record.root;
        let storage = record.storage;
        // SAFETY: only the original initialized fields and their captured amount
        // are lent. Rejection leaves all fields intact; success consumes them.
        let consumed = unsafe {
            Self::publish(
                port,
                root,
                &mut record.frame,
                &mut record.tail,
                record.retained,
                record.amount,
                storage,
                id,
                state,
                close,
                driver,
            )
        };
        if consumed.is_ready() {
            // SAFETY: publication ended the frame/child ownership. No Flow/P
            // access or fallible operation occurs before ending the same parent.
            if root.children().is_some() {
                storage.release();
            }
            unsafe { pending.release() };
        } else {
            pending.block();
        }
    }
}
