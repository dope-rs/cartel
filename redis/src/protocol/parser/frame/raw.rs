use crate::{
    Port,
    client::{self, ops::scripts::Invocation},
    port::{self, app::Root, routes::Access},
    protocol::{
        self,
        parser::{
            self,
            frame::{Array, Plan, ReplyNode},
            nodes::Tag,
            storage,
        },
    },
    value,
};
use cartel_core::reply::{
    order::{self, Cutoff},
    retain, usage,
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

/// The field must be the complete owning payload selected in this exact live node.
pub(super) unsafe fn take<'s, 'arena, 'region, T>(
    node: ReplyNode<'s, 'arena, 'region>,
    field: *const T,
) -> (T, retain::Held<'arena, 'region>) {
    // SAFETY: moving the sole payload ends the node's value ownership.
    let value = unsafe { field.read() };
    (value, unsafe { node.recycle() })
}

fn discard(
    storage: &storage::Storage<'_>,
    frame: &mut Option<Shared<resident::State<'_>>>,
    tail: &mut Option<parser::Key<parser::Occupied>>,
) {
    drop(frame.take());
    storage.tapes.release(tail.take());
}

pub struct Pending<'s, 'd> {
    pub(in crate::protocol::parser) root: parser::Node<()>,
    pub(in crate::protocol::parser) frame: Option<Shared<resident::State<'d>>>,
    pub(in crate::protocol::parser) tail: Option<parser::Key<parser::Occupied>>,
    pub(in crate::protocol::parser) amount: usage::Counted,
    pub(in crate::protocol::parser) storage: &'s storage::Storage<'d>,
}

impl Drop for Pending<'_, '_> {
    fn drop(&mut self) {
        discard(self.storage, &mut self.frame, &mut self.tail);
        if self.root.children().is_some() {
            self.storage.release();
        }
    }
}

/// The complete parser root, charge and optional child chain must belong to this storage and port.
pub(in crate::protocol::parser) unsafe fn publish<'s, 'd, const ID: u8>(
    port: &Port<'s, 'd, ID>,
    root: parser::Node<()>,
    frame: &mut Option<Shared<resident::State<'d>>>,
    tail: &mut Option<parser::Key<parser::Occupied>>,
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
        let cutoff = match frontier {
            Some([first, last]) if !first.is_empty() => last,
            Some(_) => break 'publication client::Failure::ResponseFront(order::Front::Empty),
            None => Cutoff::EMPTY,
        };
        let reps = port.lane(conn.connection());
        let region = driver.region_token();
        let mut selected = reply::raw::Push::new(reps, region);
        // SAFETY: both frontiers were observed from this Port's original arena.
        let last = unsafe { selected.is_cutoff(cutoff) };
        match selected.input() {
            Ok(target) => {
                let mut held = match target.reserve(amount) {
                    Ok(held) => held,
                    Err(usage::Acquire::Backpressure(_)) => return Poll::Pending,
                    Err(usage::Acquire::Capacity(cause)) => {
                        break 'publication client::Failure::ResponseCapacity(cause);
                    }
                };
                held.get_mut().write(match root.parts() {
                    (Tag::Nil, _) => value::Event::Nil,
                    (Tag::Ok, _) => value::Event::Ok,
                    (Tag::Integer, value) => value::Event::Integer(value),
                    (Tag::Status, _) => value::Event::Status(frame.take().unwrap_or_default()),
                    (Tag::Bulk, _) => value::Event::Bulk(frame.take().unwrap_or_default()),
                    (Tag::Error, _) => value::Event::Error(frame.take().unwrap_or_default()),
                    (Tag::Array, len) => value::Event::Array(Array {
                        frame: frame.take().unwrap_or_default(),
                        nodes: storage::Tape {
                            pool: MaybeUninit::new(&storage.tapes),
                            tail: tail.take(),
                            len: amount.values().get() - 1,
                        },
                        len: len as u32,
                    }),
                });
                // SAFETY: the complete value was written with its parser-issued charge.
                unsafe { held.assume_init() };
            }
            Err(order::Front::Detached) => {
                discard(storage, frame, tail);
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
    discard(storage, frame, tail);
    Poll::Ready(())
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
        // SAFETY: this pending record carries the original root, charge and tape pool.
        let consumed = unsafe {
            publish(
                port,
                root,
                &mut record.frame,
                &mut record.tail,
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
