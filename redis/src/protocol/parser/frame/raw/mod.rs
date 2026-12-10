use crate::{
    Bytes, Port, ReplyFailure, client,
    port::{
        self,
        routes::{Access, slot::Slot},
    },
    protocol::ConnState,
    protocol::parser::{
        self, Delivery, Node,
        frame::{
            Array, Bulk, Groups, Iter, Maybe, NonemptyArray, Reply, ReplyNode, Row, Scored,
            reply::sealed::actual, rows,
        },
        sealed,
        storage::{self, sealed::Tag},
    },
    value::{
        Event,
        numeric::Numeric,
        reply::{Decode, Expectation, Failure, Output},
    },
};
use cartel_core::reply::{
    self,
    order::{self, Cutoff},
    retain, usage,
};
use dope::{
    core::driver::{self, route},
    manifold::client::{close, conn},
};
use o3::{
    buffer::{self, hold, resident, storage::Shared},
    mem::{Rejected, rc, slot},
};
use std::{convert::Infallible, marker::PhantomData};
use std::{mem::MaybeUninit, num::NonZero, ops::ControlFlow, ptr::NonNull, str, task::Poll};

mod resume;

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
        Some(span) => share(&frame, span)?,
        None => crate::Bytes::default(),
    };
    // SAFETY: right retains the original frame and its admitted nonempty span.
    Ok((
        left,
        crate::Bytes::project(unsafe { buffer::raw::Input::from_parts(frame, right) }),
    ))
}

pub(super) fn share<'a, 'd>(
    frame: &crate::Bytes<'a, 'd>,
    span: (u32, NonZero<u32>),
) -> Result<crate::Bytes<'a, 'd>, rc::Error> {
    // SAFETY: the private callers pass a parsed nonempty span of this frame.
    crate::Bytes::try_project(unsafe { buffer::raw::Input::from_parts(frame, span) })
}

pub(super) fn optional<'s, 'a, 'd>(
    groups: Groups<'s, 'a, 'd, 1, super::Maybe>,
    index: usize,
) -> Option<(NonemptyArray<'s, 'a, 'd>, usize)> {
    let len = groups.len();
    let node = (index < len).then_some(groups.owner).and_then(Result::ok)?;
    // SAFETY: the admitted index implies a positive cursor with a first key.
    let first = unsafe { groups.cursor.next.assume_init() };
    // SAFETY: the group owns this selected array and its cursor.
    Some(((unsafe { Batch::select(groups.source, node) }, first), len))
}

pub(super) struct Batch<'s, 'arena, 'd, P> {
    node: ReplyNode<'s, 'arena, 'd>,
    field: P,
}

pub struct Item<'i, 'a, 's, 'd, K>(
    pub(super) &'a Array<'s, 'd>,
    pub(super) &'i mut parser::Key<parser::Occupied>,
    PhantomData<K>,
);

pub trait Read: Sized {
    type Item<'a>;
    fn read<'a>(item: Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a>;
}

pub(super) fn pop<'i, 'a, 's, 'd, K>(
    iter: &'i mut Iter<'a, 's, 'd, K>,
) -> Option<Item<'i, 'a, 's, 'd, K>> {
    let next = iter.cursor.pop()?;
    // SAFETY: a positive cursor and this source were borrowed from the same live batch.
    Some(Item(unsafe { iter.source.as_ref() }, next, PhantomData))
}

impl Read for Scored<true> {
    type Item<'a> = (&'a str, f64);

    fn read<'a>(item: Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a> {
        let (span, score) = item.0.nodes.scored(item.1);
        // SAFETY: construction validated every member of this unchanged frame.
        let member = unsafe { str::from_utf8_unchecked(item.0.slice(span)) };
        (member, score)
    }
}

pub(crate) fn finish<'s, 'a, 'd: 'a, S: rows::Shape, F, const ID: u8, const N: usize>(
    wire: Reply<'s, 'a, 'd, ID>,
) -> Result<Option<rows::Executed<'s, 'a, 'd, S, F>>, ReplyFailure<'a, 'd, ID>> {
    match wire.value() {
        Event::Array(array) if array.len() == N => {
            // SAFETY: the original node owns the whole matched array.
            let array = unsafe { Batch::select(NonNull::from(array), wire.0) };
            Ok(Some(rows::Executed::prepare(array)))
        }
        Event::Array(array) => Err(Decode::ArrayLength {
            expected: N,
            actual: array.len(),
        }
        .into()),
        Event::Nil => Ok(None),
        _ => Err(actual(wire, Expectation::ArrayOrNil)),
    }
}

pub(super) fn array<
    's,
    'a,
    'd: 'a,
    const N: usize,
    const ID: u8,
    R: Output<NonemptyArray<'s, 'a, 'd>>,
>(
    wire: Reply<'s, 'a, 'd, ID>,
) -> Result<R, ReplyFailure<'a, 'd, ID>> {
    let len = match wire.value() {
        Event::Array(array) | Event::Map(array) | Event::Set(array) => {
            let len = array.len();
            if (N == 0 || len == N)
                && let Some(first) = array.nodes.first()
            {
                // SAFETY: the original node owns the matched array and its selected first key.
                let owner = unsafe { Batch::select(NonNull::from(array), wire.0) };
                return Ok(R::from((owner, first)));
            }
            len
        }
        Event::Nil => 0,
        _ => return Err(actual(wire, Expectation::Array)),
    };
    match (N, R::NIL) {
        (0, Some(empty)) => Ok(empty),
        _ => Err(Decode::ArrayLength {
            expected: N,
            actual: len,
        }
        .into()),
    }
}

pub(super) fn number<'a, 'd: 'a, const ID: u8, N: Numeric, R: Output<N>>(
    wire: Reply<'_, 'a, 'd, ID>,
) -> Result<R, Failure<crate::Error<'d, ID>, crate::Bytes<'a, 'd>>> {
    let scalar = match wire.0.get() {
        Event::Nil if let Some(nil) = R::NIL => Ok(nil),
        Event::Integer(n) => N::integer(*n).map(R::from),
        Event::Double(n) if let Some(value) = N::double(*n) => Ok(R::from(value)),
        Event::Bulk(bytes) | Event::Status(bytes) => {
            // SAFETY: this field is the sole owning payload of the matched node.
            let owner = unsafe { Batch::select(NonNull::from(bytes), wire.0) };
            return match N::parse(owner.get().as_ref()) {
                Ok(value) => {
                    drop(owner.into_parts());
                    Ok(R::from(value))
                }
                Err(err) => Err(N::failure(err, owner)),
            };
        }
        _ => return Err(actual(wire, R::EXPECTED)),
    };
    // SAFETY: the scalar has no remaining owning fields.
    drop(unsafe { wire.0.recycle() });
    scalar
}

impl<'a, 'd> From<Batch<'_, 'a, 'd, NonNull<Shared<resident::State<'d>>>>>
    for crate::Bytes<'a, 'd>
{
    fn from(selected: Batch<'_, 'a, 'd, NonNull<Shared<resident::State<'d>>>>) -> Self {
        let (bytes, held) = selected.into_parts();
        Bytes::new(bytes, held.into_parts().0)
    }
}

impl<'s, 'a, 'd, T> Batch<'s, 'a, 'd, NonNull<T>> {
    /// The field must be the complete owning payload of this node.
    pub(super) unsafe fn select(field: NonNull<T>, node: ReplyNode<'s, 'a, 'd>) -> Self {
        Self { node, field }
    }

    pub(super) fn get(&self) -> &T {
        // SAFETY: the selected field lives in this owner's original slot.
        unsafe { self.field.as_ref() }
    }

    pub(super) fn into_parts(self) -> (T, retain::Held<'a, 'd>) {
        // SAFETY: the sole selected field and the recycled node are inseparable.
        unsafe { (self.field.read(), self.node.recycle()) }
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

pub(super) fn nullable_array<'a, const N: usize>(
    groups: &'a Groups<'_, '_, '_, 1, Maybe>,
) -> Result<[Option<&'a [u8]>; N], storage::Length> {
    let (source, mut next) = exact::<N, _>(groups)?;
    Ok([(); N].map(|()| Maybe::read(Item(source, &mut next, PhantomData))))
}

pub(super) fn take_exact<'s, 'arena, 'd, const N: usize>(
    groups: Groups<'s, 'arena, 'd, 1>,
) -> Result<NonemptyArray<'s, 'arena, 'd>, Rejected<Groups<'s, 'arena, 'd, 1>, storage::Length>> {
    match exact::<N, _>(&groups) {
        Ok((array, first)) => {
            let array = NonNull::from(array);
            let Ok(owner) = groups.owner;
            // SAFETY: exact selected this array in the consumed group owner.
            Ok((unsafe { Batch::select(array, owner) }, first))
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
    unsafe { Batch::select(groups.source, owner) }.into_parts()
}

type Retained<'d> = MaybeUninit<Shared<resident::State<'d>>>;
type Payload<'a, 'd> = (&'a mut Retained<'d>, &'a mut Option<parser::Ends>);

pub(in crate::protocol::parser) struct Parsed<'s, 'd> {
    pub(in crate::protocol::parser) root: Node<()>,
    pub(in crate::protocol::parser) amount: usage::Counted,
    pub(in crate::protocol::parser) storage: &'s storage::Storage<'d>,
    pub(in crate::protocol::parser) delivery: Delivery,
}

pub struct Pending<'s, 'd> {
    pub(in crate::protocol::parser) parsed: Parsed<'s, 'd>,
    pub(in crate::protocol::parser) frame: Retained<'d>,
    pub(in crate::protocol::parser) ends: Option<parser::Ends>,
}

pub(in crate::protocol::parser) trait Input<'d> {
    type Error;
    /// Returns whether the input was the transaction acknowledgement, which is not retained.
    fn retain(self, status: bool, frame: &mut Retained<'d>) -> Result<bool, Self::Error>;
}

impl<'d> Input<'d> for () {
    type Error = Infallible;
    fn retain(self, _: bool, _: &mut Retained<'d>) -> Result<bool, Infallible> {
        Ok(false)
    }
}

impl<'d, S: hold::raw::Retain<'d> + ?Sized> Input<'d>
    for (buffer::View<'_, S>, &resident::Budget<'d>)
{
    type Error = hold::Error;
    fn retain(self, status: bool, frame: &mut Retained<'d>) -> Result<bool, hold::Error> {
        if status && self.0.as_slice() == b"QUEUED" {
            return Ok(true);
        }
        _ = sealed::retain(self.0, self.1, frame)?.into_uninit();
        Ok(false)
    }
}

impl Drop for Pending<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: a dropped Pending still owns its initialized frame and tape.
        unsafe { self.parsed.discard((&mut self.frame, &mut self.ends)) };
        self.release_lane();
    }
}

impl Pending<'_, '_> {
    fn release_lane(&self) {
        if self.parsed.amount.values().get() > 1 {
            self.parsed.storage.release();
        }
    }
}

impl<'s, 'd> Parsed<'s, 'd> {
    /// Payload roots still own the initialized frame and its original tape.
    unsafe fn discard(&self, (frame, ends): Payload<'_, '_>) {
        if self.delivery != Delivery::Queued {
            unsafe { frame.assume_init_drop() };
            self.storage.tapes.release(ends.take().as_ref());
        }
    }

    /// The source extent or initialized frame and the child chain belong to this root.
    pub(in crate::protocol::parser) unsafe fn publish<const ID: u8, I: Input<'d>>(
        &mut self,
        (port, bound): (
            &Port<'s, 'd, ID>,
            Option<(Slot<'_, 'd, ID>, Option<Access>)>,
        ),
        (frame, ends): Payload<'_, 'd>,
        input: I,
        (token, state): (conn::Id<'d, route::KeyTag<ID>>, &mut ConnState<'_, 's, 'd>),
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<Poll<()>, I::Error> {
        let protocol = close::Reason::Protocol;
        let region = driver.region_token();
        let target = 'target: {
            let Some((conn, access)) = bound else {
                break 'target Err(client::Failure::UnexpectedResponse);
            };
            let cutoff = match (access, self.delivery) {
                (Some(Access::Subscriber), Delivery::Reply | Delivery::Queued) => {
                    break 'target Err(client::Failure::UnexpectedResponse);
                }
                (Some(Access::Subscriber), Delivery::Push) => Some(Cutoff::EMPTY),
                (_, Delivery::Push) => break 'target Ok(None),
                (None, _) => None,
                (Some(_), _) => {
                    let Some(last) = state.frontier() else {
                        break 'target Err(client::Failure::ResponseFront(order::Front::Empty));
                    };
                    Some(last)
                }
            };
            Ok(Some((
                conn,
                access,
                cutoff,
                reply::raw::Push::new(port.lane(token), region),
            )))
        };
        let queued = matches!(self.root.tag(), Tag::Status)
            && matches!(&target, Ok(Some((_, _, _, front))) if matches!(front.tag(), Some(Some(_))));
        if input.retain(queued, frame)? {
            self.delivery = Delivery::Queued;
        }
        let (failure, reason) = 'publication: {
            let (conn, access, cutoff, mut selected) = match target {
                Ok(Some(target)) => target,
                Ok(None) => {
                    unsafe { self.discard((frame, ends)) };
                    return Ok(Poll::Ready(()));
                }
                Err(failure) => break 'publication (failure, protocol),
            };
            let result = if self.delivery == Delivery::Queued {
                selected.ack(self.amount, cutoff)
            } else {
                selected.reserve(self.amount).map(|mut held| {
                    let item = held.get_mut();
                    // SAFETY: each payload arm consumes the initialized frame once.
                    unsafe {
                        let payload = || frame.assume_init_read();
                        let array = |len| Array {
                            frame: payload(),
                            nodes: self.storage.tapes.finish(ends.take()),
                            count: self.amount.values().get() - 1,
                            len,
                        };
                        item.write(self.root.kind().map(|_span| payload(), array));
                        held.complete(cutoff)
                    }
                })
            };
            let (depth, clear) = match result {
                Ok(done) => done,
                Err(usage::InsertError::Backpressure { .. }) => return Ok(Poll::Pending),
                Err(usage::InsertError::Capacity { cause, .. }) => {
                    let reason = close::Reason::Capacity(close::Capacity::IngressRetention);
                    break 'publication (client::Failure::ResponseCapacity(cause), reason);
                }
                Err(usage::InsertError::Front { front, .. }) => match front {
                    order::Front::Empty if self.delivery == Delivery::Push => {
                        return Ok(Poll::Pending);
                    }
                    order::Front::Detached => unsafe {
                        self.discard((frame, ends));
                        let clear =
                            cutoff.is_some_and(|end| end.is_empty() || selected.is_cutoff(end));
                        (selected.complete(), clear)
                    },
                    _ => break 'publication (client::Failure::ResponseFront(front), protocol),
                },
            };
            if self.delivery == Delivery::Subscribe {
                conn.subscribed();
            }
            if clear {
                state.clear_cutoff();
            }
            if let Some(access @ (Access::Shared | Access::Released)) = access
                && port::is_drained(depth, port.request_lane(token), region)
            {
                conn.ready(port, access);
            }
            return Ok(Poll::Ready(()));
        };
        let rule = close::Directive::reconnect(reason);
        port.fail_reply(failure, token, rule, close, driver);
        unsafe { self.discard((frame, ends)) };
        Ok(Poll::Ready(()))
    }
}
