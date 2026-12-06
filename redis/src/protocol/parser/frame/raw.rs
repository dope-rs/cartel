use crate::{
    Port,
    client::{self, ops::scripts::Invocation},
    port::{self, app::Root, routes::Access},
    protocol::{
        self,
        parser::{
            self,
            frame::{
                Aggregate, Array, ArrayNode, Bulk, Groups, Iter, Plan, Reply, ReplyNode, Row,
                Scored, groups::fault::Fault, reply::sealed::actual,
            },
            storage,
            storage::sealed::Tag,
        },
    },
    value::{
        self,
        numeric::Numeric,
        reply::{Expectation, Failure},
    },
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
use o3::{
    buffer::{self, resident, storage::Shared},
    mem::{Rejected, rc, slot},
};
use std::{ops::ControlFlow, ptr::NonNull, str, task::Poll};

pub(super) fn bytes(frame: &[u8], span: parser::Span) -> &[u8] {
    // SAFETY: each private caller uses its original immutable frame and span.
    unsafe { frame.get_unchecked(span.range()) }
}

pub(super) fn project<'a, 'd>(
    frame: crate::Bytes<'a, 'd>,
    span: parser::Span,
) -> crate::Bytes<'a, 'd> {
    let Some(range) = span.nonempty() else {
        return crate::Bytes::default();
    };
    // SAFETY: the private caller consumes the frame which admitted this span.
    crate::Bytes::project(unsafe { buffer::raw::Input::from_parts(frame, range) })
}

pub(super) fn pair<'a, 'd>(
    frame: crate::Bytes<'a, 'd>,
    [first, second]: [parser::Span; 2],
) -> Result<(crate::Bytes<'a, 'd>, crate::Bytes<'a, 'd>), rc::Error> {
    let Some(right) = second.nonempty() else {
        return Ok((project(frame, first), crate::Bytes::default()));
    };
    let left = match first.nonempty() {
        // SAFETY: the parser admitted this positive span on the unchanged frame.
        Some(span) => {
            crate::Bytes::try_project(unsafe { buffer::raw::Input::from_parts(&frame, span) })?
        }
        None => crate::Bytes::default(),
    };
    // SAFETY: right retains the original frame and its admitted nonempty span.
    Ok((
        left,
        crate::Bytes::project(unsafe { buffer::raw::Input::from_parts(frame, right) }),
    ))
}

pub(super) struct Batch<'s, 'arena, 'd, P> {
    node: ReplyNode<'s, 'arena, 'd>,
    field: P,
}

pub(super) fn pop<'i, 'a, 's, 'd, K>(
    iter: &'i mut Iter<'a, 's, 'd, K>,
) -> Option<(&'a Array<'s, 'd>, &'i mut parser::Key<parser::Occupied>)> {
    let next = iter.cursor.pop()?;
    // SAFETY: a positive cursor and this source were borrowed from the same live batch.
    Some((unsafe { iter.source.as_ref() }, next))
}

pub(super) fn next_text<'a>(iter: &mut Iter<'a, '_, '_, Scored<true>>) -> Option<(&'a str, f64)> {
    let (source, next) = pop(iter)?;
    let (span, score) = source.nodes.scored(next);
    // SAFETY: construction validated every member of this unchanged frame.
    Some((
        unsafe { str::from_utf8_unchecked(source.slice(span)) },
        score,
    ))
}

pub(super) fn aggregate<'s, 'arena, 'd, const ID: u8>(
    wire: Reply<'s, 'arena, 'd, ID>,
) -> Aggregate<'s, 'arena, 'd, ID> {
    match wire.0.get() {
        value::Event::Array(array) => {
            let array = NonNull::from(array);
            Aggregate::Array(Batch {
                node: wire.0,
                field: array,
            })
        }
        value::Event::Nil => Aggregate::Nil(Batch {
            node: wire.0,
            field: (),
        }),
        _ => Aggregate::Other(wire),
    }
}

pub(super) fn number<'a, 'd: 'a, const ID: u8, N: Numeric>(
    wire: Reply<'_, 'a, 'd, ID>,
    expected: Expectation,
) -> Result<N, Failure<crate::Error<'d, ID>, crate::Bytes<'a, 'd>>> {
    match wire.0.get() {
        value::Event::Integer(n) => N::integer(*n),
        value::Event::Bulk(bytes) | value::Event::Status(bytes) => match N::parse(bytes.as_ref()) {
            Ok(value) => Ok(value),
            Err(cause) => {
                let field = NonNull::from(bytes);
                Err(N::failure(
                    cause,
                    Batch {
                        node: wire.0,
                        field,
                    },
                ))
            }
        },
        _ => Err(actual(wire, expected)),
    }
}

impl<'a, 'd> From<Batch<'_, 'a, 'd, NonNull<Shared<resident::State<'d>>>>>
    for crate::Bytes<'a, 'd>
{
    fn from(selected: Batch<'_, 'a, 'd, NonNull<Shared<resident::State<'d>>>>) -> Self {
        let (bytes, held) = selected.into_parts();
        Self::new(bytes, held.into_parts().0)
    }
}

impl<'a, 'd, T> Batch<'_, 'a, 'd, NonNull<T>> {
    pub(super) fn get(&self) -> &T {
        // SAFETY: the selected field lives in this owner's original slot.
        unsafe { self.field.as_ref() }
    }

    pub(super) fn into_parts(self) -> (T, retain::Held<'a, 'd>) {
        // SAFETY: the sole selected field and the recycled node are inseparable.
        unsafe { take(self.node, self.field.as_ptr()) }
    }
}

impl<'s, 'arena, 'd> Batch<'s, 'arena, 'd, NonNull<Array<'s, 'd>>> {
    pub(super) fn groups<const W: usize, K>(
        self,
        cursor: parser::Cursor<K>,
    ) -> Groups<'s, 'arena, 'd, W, K> {
        Groups {
            owner: Ok(self.node),
            source: self.field,
            cursor,
        }
    }
}

impl<'s, 'arena, 'd> Batch<'s, 'arena, 'd, ()> {
    pub(super) fn groups<const W: usize, K>(self) -> Groups<'s, 'arena, 'd, W, K> {
        Groups {
            owner: Ok(self.node),
            source: NonNull::dangling(),
            cursor: parser::Cursor::empty(),
        }
    }

    pub(super) fn release(self) -> retain::Held<'arena, 'd> {
        // SAFETY: selection proved Nil, which owns no payload.
        unsafe { self.node.recycle() }
    }
}

pub(super) fn exact<'a, 's, 'arena, 'd, const N: usize, K>(
    groups: &'a Groups<'s, 'arena, 'd, 1, K>,
) -> Result<(&'a Array<'s, 'd>, parser::Key<parser::Occupied>), storage::Length> {
    const { assert!(N != 0 && N <= u32::MAX as usize) };
    let actual = groups.len();
    if actual != N {
        return Err(storage::Length { width: N, actual });
    }
    // SAFETY: positive cardinality proves both fields in this same group.
    Ok(unsafe { (groups.source.as_ref(), groups.cursor.next.assume_init()) })
}

pub(super) fn take_exact<'s, 'arena, 'd, const N: usize>(
    groups: Groups<'s, 'arena, 'd, 1>,
) -> Result<
    (ArrayNode<'s, 'arena, 'd>, parser::Key<parser::Occupied>),
    Rejected<Groups<'s, 'arena, 'd, 1>, storage::Length>,
> {
    match exact::<N, _>(&groups) {
        Ok((array, first)) => {
            let array = NonNull::from(array);
            let Ok(owner) = groups.owner;
            Ok((
                Batch {
                    node: owner,
                    field: array,
                },
                first,
            ))
        }
        Err(error) => Err(Rejected::new(groups, error)),
    }
}

pub(super) fn next_row<'p, 's, 'arena, 'd, const W: usize>(
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'd, W>>,
    mut cursor: parser::Cursor<Bulk<W>>,
) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'd, W>>, Row<'p, 's, 'arena, 'd, W>> {
    let Some(next) = cursor.pop() else {
        return ControlFlow::Break(owner);
    };
    // SAFETY: the caller advances this owner's admitted positive row cursor.
    let spans = unsafe { owner.source.as_ref() }.nodes.bulks::<W>(next);
    ControlFlow::Continue(Row {
        owner,
        cursor,
        spans,
    })
}

pub(super) fn row<'a, 's, 'd, const W: usize>(
    row: &'a Row<'_, 's, '_, 'd, W>,
) -> &'a Array<'s, 'd> {
    // SAFETY: construction selected a positive row in this live slot.
    unsafe { row.owner.source.as_ref() }
}

pub(super) fn take_row<'s, 'arena, 'd, const W: usize>(
    row: Row<'_, 's, 'arena, 'd, W>,
) -> (Array<'s, 'd>, retain::Held<'arena, 'd>) {
    let groups = row.owner.into_inner();
    let Ok(owner) = groups.owner;
    // SAFETY: this row owns the selected Array and has ended all field loans.
    unsafe { take(owner, groups.source.as_ptr()) }
}

impl<'s, 'arena, 'region> Batch<'s, 'arena, 'region, NonNull<Array<'s, 'region>>> {
    pub(super) fn failure<const ID: u8>(
        self,
        error: Fault,
    ) -> Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>> {
        let (Array { frame, nodes, .. }, keep) = self.into_parts();
        let failure = error.into_reply(frame, keep);
        drop(nodes);
        failure
    }

    pub(super) fn reject<const ID: u8>(
        self,
        error: Fault,
    ) -> Failure<crate::Error<'region, ID>, crate::Bytes<'arena, 'region>> {
        let (Array { frame, nodes, .. }, keep) = self.into_parts();
        drop(nodes);
        error.into_reply(frame, keep)
    }
}

/// The field must be the complete owning payload selected in this exact live node.
pub(super) unsafe fn take<'s, 'arena, 'region, T>(
    node: ReplyNode<'s, 'arena, 'region>,
    field: *const T,
) -> (T, retain::Held<'arena, 'region>) {
    // SAFETY: moving the sole payload ends the node's value ownership.
    let value = unsafe { field.read() };
    (value, unsafe { node.recycle() })
}

type Payload<'a, 'd> = (
    &'a mut Option<Shared<resident::State<'d>>>,
    &'a mut Option<parser::Key<parser::Occupied>>,
);

fn discard(storage: &storage::Storage<'_>, (frame, tail): Payload<'_, '_>) {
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
        discard(self.storage, (&mut self.frame, &mut self.tail));
        if self.root.children().is_some() {
            self.storage.release();
        }
    }
}

/// The complete parser root, charge and optional child chain must belong to this storage and port.
pub(in crate::protocol::parser) unsafe fn publish<'s, 'd, const ID: u8>(
    port: &Port<'s, 'd, ID>,
    (root, amount, storage): (parser::Node<()>, usage::Counted, &'s storage::Storage<'d>),
    (frame, tail): Payload<'_, 'd>,
    token: conn::Id<'d, route::KeyTag<ID>>,
    state: &protocol::ConnState,
    close: &impl close::Request,
    driver: &mut driver::Local<'d>,
) -> Poll<()> {
    use cartel_core::reply;
    let failure = 'publication: {
        let Some((conn, access)) = port.routes.bound(token) else {
            break 'publication client::Failure::UnexpectedResponse;
        };
        let cutoff = if access.is_some() {
            let [first, last] = conn.frontier();
            if first.is_empty() {
                break 'publication client::Failure::ResponseFront(order::Front::Empty);
            }
            last
        } else {
            Cutoff::EMPTY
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
                        nodes: storage.tapes.finish(tail.take(), amount.values().get() - 1),
                        len: len as u32,
                    }),
                });
                // SAFETY: the complete value was written with its parser-issued charge.
                unsafe { held.assume_init() };
            }
            Err(order::Front::Detached) => {
                discard(storage, (frame, tail));
            }
            Err(front) => break 'publication client::Failure::ResponseFront(front),
        }
        let depth = selected.complete();
        port.activity.wake_send();
        if let Some(mode) = access {
            conn.advance(last);
            if mode == Access::Shared
                && matches!(
                    port::publish(&conn, depth, port.request_lane(conn.connection()), region),
                    port::Link::Added
                )
            {
                port.activity.wake_lease();
            }
        }
        return Poll::Ready(());
    };
    port.fail_reply(failure, token, state, close, driver);
    discard(storage, (frame, tail));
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
                (root, record.amount, storage),
                (&mut record.frame, &mut record.tail),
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
