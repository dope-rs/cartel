use crate::{
    Bytes, Port, ReplyFailure, Stored, client,
    port::{
        self,
        routes::{Access, slot::Slot},
    },
    protocol::parser::{
        self, Delivery, Node,
        frame::{
            Archive, Array, ArrayNode, Bulk, Data, GroupNode, Groups, Held, Maybe, Reader, Reply,
            Row, groups::Owner, reply::sealed::mismatch, rows,
        },
        sealed,
        storage::{Length, Storage, sealed::Tag},
    },
    protocol::{ConnState, Cutoff},
    value::{
        Event,
        numeric::Numeric,
        reply::{Decode, Expectation, Failure, Output},
    },
};
use cartel_core::reply::{input, order, store, usage};
use dope::{
    core::driver::{self, route},
    manifold::client::{close, conn},
};
use o3::{
    buffer::{self, hold, resident, storage},
    mem::{self, rc, slot},
};
use std::{convert::Infallible, iter, marker::PhantomData};
use std::{
    mem::{MaybeUninit, replace},
    ops::ControlFlow,
    task::Poll,
};

mod pending;
pub use pending::Pending;

pub(super) fn project<'a, 'd>(
    frame: crate::Bytes<'a, 'd>,
    span: parser::Span,
) -> crate::Bytes<'a, 'd> {
    let Some(bytes) = frame.project(span.range()) else {
        unreachable!("range")
    };
    bytes
}

pub(super) fn pair<'a, 'd>(
    frame: crate::Bytes<'a, 'd>,
    [first, second]: [parser::Span; 2],
) -> Result<(crate::Bytes<'a, 'd>, crate::Bytes<'a, 'd>), rc::Error> {
    if second.nonempty().is_none() {
        return Ok((project(frame, first), crate::Bytes::default()));
    }
    Ok((share(&frame, first)?, project(frame, second)))
}

pub(super) fn share<'a, 'd>(
    frame: &crate::Bytes<'a, 'd>,
    span: parser::Span,
) -> Result<crate::Bytes<'a, 'd>, rc::Error> {
    let Some(bytes) = frame.try_project(span.range())? else {
        unreachable!("range")
    };
    Ok(bytes)
}

pub(super) fn advance<P, S>(cursor: &mut parser::Cursor<'_, '_, P, S>) -> Node {
    let Some((tag, body)) = cursor.next() else {
        unreachable!("tape")
    };
    Node::atom(tag, body)
}

pub(super) fn resume<'a, 's, 'd, const I: usize>(
    archive: &'a Archive<'s, 'd>,
) -> Reader<'a, 's, 'd> {
    Reader {
        cursor: archive.section().resume::<I>().with_state(0),
    }
}

pub(super) fn select<const W: usize, const I: usize, const NEXT: usize>(
    archive: &Archive<'_, '_>,
) -> [parser::Span; W] {
    let mut walk = archive.section().at::<I>();
    let mut row = walk.borrow();
    let spans = [(); W].map(|()| {
        let Some((_, body)) = row.shift() else {
            unreachable!("tape")
        };
        parser::Span(body.get())
    });
    if NEXT != 0 {
        row.save::<1>();
    }
    spans
}

pub(super) fn optional<'s, 'a, 'd>(
    groups: Groups<'s, 'a, 'd, 1, Maybe>,
    index: usize,
) -> Option<(GroupNode<'s, 'a, 'd>, usize)> {
    let Owner::Rows(batch, len) = groups.owner else {
        return None;
    };
    (index < len as usize).then_some((batch, len as usize))
}

pub struct Item<'i, 'a, 's, 'd, K>(
    pub(super) &'i mut Reader<'a, 's, 'd>,
    pub(super) PhantomData<K>,
);

pub trait Read: Sized {
    type Item<'a>;
    fn read<'a>(item: Item<'_, 'a, '_, '_, Self>) -> Self::Item<'a>;
}

type Pairs<'r, 's, 'd> = storage::raw::Pairs<parser::Cursor<'r, 's, (Data<'d>, bool, u32)>>;
pub struct ScoreIter<'r, 's, 'd>(pub(super) Option<Pairs<'r, 's, 'd>>);

impl<'r> Iterator for ScoreIter<'r, '_, '_> {
    type Item = (&'r str, f64);

    fn next(&mut self) -> Option<Self::Item> {
        let (member, score) = self.0.as_mut()?.next()?;
        Some((member, f64::from_bits(score)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.as_ref().map_or((0, Some(0)), Iterator::size_hint)
    }
}

impl ExactSizeIterator for ScoreIter<'_, '_, '_> {}
impl iter::FusedIterator for ScoreIter<'_, '_, '_> {}

pub(crate) fn finish<'s, 'a, 'd: 'a, S: rows::Shape, F, const ID: u8, const N: usize>(
    wire: Reply<'s, 'a, 'd, ID>,
) -> Result<Option<rows::Executed<'s, 'a, 'd, S, F>>, ReplyFailure<'a, 'd, ID>> {
    let (event, seat) = wire.0.take_with();
    match event {
        Event::Array(array) if array.len() == N => Ok(Some(rows::Executed::prepare(array, seat))),
        Event::Array(array) => Err(Decode::ArrayLength {
            expected: N,
            actual: array.len(),
        }
        .into()),
        Event::Nil => Ok(None),
        event => Err(mismatch(event, seat.into_inner(), Expectation::ArrayOrNil)),
    }
}

pub(super) fn array<
    's,
    'a,
    'd: 'a,
    const N: usize,
    const ID: u8,
    R: Output<ArrayNode<'s, 'a, 'd>>,
>(
    wire: Reply<'s, 'a, 'd, ID>,
) -> Result<R, ReplyFailure<'a, 'd, ID>> {
    let (event, seat) = wire.0.take_with();
    let len = match event {
        Event::Array(array) | Event::Map(array) | Event::Set(array) => {
            let len = array.len();
            if len != 0 && (N == 0 || len == N) {
                return Ok(R::from((array, seat)));
            }
            len
        }
        Event::Nil => 0,
        event => return Err(mismatch(event, seat.into_inner(), Expectation::Array)),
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
    let (event, held) = wire.0.into_parts();
    match event {
        Event::Nil if let Some(nil) = R::NIL => Ok(nil),
        Event::Integer(n) => N::integer(n).map(R::from),
        Event::Double(n) if let Some(value) = N::double(n) => Ok(R::from(value)),
        Event::Bulk(bytes) | Event::Status(bytes) => match N::parse(bytes.as_ref()) {
            Ok(value) => Ok(R::from(value)),
            Err(err) => Err(N::failure(err, Bytes::new(bytes, held.bytes))),
        },
        event => Err(mismatch(event, held, R::EXPECTED)),
    }
}

pub(super) fn exact<const N: usize, K>(groups: &Groups<'_, '_, '_, 1, K>) -> Result<(), Length> {
    let width = Bulk::<N>::WIDTH.get() as usize;
    let actual = groups.len();
    if actual != width {
        return Err(Length { width, actual });
    }
    Ok(())
}

pub(super) fn maybe_array<'a, const N: usize>(
    groups: &'a Groups<'_, '_, '_, 1, Maybe>,
) -> Result<[Option<&'a [u8]>; N], Length> {
    exact::<N, _>(groups)?;
    let mut reader = resume::<0>(groups.archive());
    Ok([(); N].map(|()| Maybe::read(Item(&mut reader, PhantomData))))
}

pub(super) fn next_row<'p, 's, 'arena, 'd, const W: usize, const I: usize>(
    owner: slot::Occupied<'p, Groups<'s, 'arena, 'd, W>>,
    left: u32,
) -> ControlFlow<slot::Occupied<'p, Groups<'s, 'arena, 'd, W>>, Row<'p, 's, 'arena, 'd, W>> {
    if left == 0 {
        return ControlFlow::Break(owner);
    }
    let spans = select::<W, I, 1>(owner.archive());
    ControlFlow::Continue(Row {
        owner,
        remaining: left - 1,
        spans,
    })
}

pub(super) fn take_row<'s, 'arena, 'd, const W: usize>(
    row: Row<'_, 's, 'arena, 'd, W>,
) -> (Data<'d>, Held<'arena, 'd>) {
    row.owner.into_inner().take_frame()
}

type Retained<'d> = mem::raw::Storage<Data<'d>>;
type Filled<'a, 'd> = slot::Occupied<'a, Data<'d>, (), slot::Tagged>;
type Payload<'a, 's, 'd> = (&'a mut Retained<'d>, &'a mut parser::Tape<'s>);

struct Root<'a, 's, 'd>(&'a Parsed<'s, 'd>, Filled<'a, 'd>, &'a mut parser::Tape<'s>);

impl usage::Footprint for Root<'_, '_, '_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        self.0.amount
    }
}

impl<'s, 'd> input::Record<Stored<'s, 'd>> for Root<'_, 's, 'd> {
    type Error = Infallible;

    fn try_write<'p, B>(
        self,
        out: slot::Vacant<'p, Stored<'s, 'd>, B>,
    ) -> Result<slot::Occupied<'p, Stored<'s, 'd>, B>, Self::Error> {
        Ok(out.insert(self.0.root.event(self)))
    }
}

impl<'s, 'd> parser::Source<Data<'d>, Array<'s, 'd>> for Root<'_, 's, 'd> {
    fn bytes(self, _: parser::Span) -> Data<'d> {
        self.1.take().0
    }

    fn group(self, len: u32) -> Array<'s, 'd> {
        let Self(parsed, frame, ends) = self;
        Array {
            nodes: replace(ends, parsed.storage.tapes.chain()).bind(frame.take().0),
            count: parsed.amount.values().get() - 1,
            len,
        }
    }
}

pub(in crate::protocol::parser) struct Parsed<'s, 'd> {
    pub(in crate::protocol::parser) root: Node,
    pub(in crate::protocol::parser) amount: usage::Counted,
    pub(in crate::protocol::parser) storage: &'s Storage<'d>,
    pub(in crate::protocol::parser) delivery: Delivery,
}

pub(in crate::protocol::parser) trait Input<'d> {
    type Error;
    fn retain<'a>(
        self,
        status: bool,
        frame: &'a mut Retained<'d>,
    ) -> Result<Option<Filled<'a, 'd>>, Self::Error>;
}

impl<'d> Input<'d> for () {
    type Error = Infallible;
    fn retain<'a>(
        self,
        _: bool,
        frame: &'a mut Retained<'d>,
    ) -> Result<Option<Filled<'a, 'd>>, Infallible> {
        Ok(frame.occupied())
    }
}

impl<'d, S: hold::raw::Retain<'d> + ?Sized> Input<'d>
    for (buffer::View<'_, S>, &resident::Budget<'d, S::Payer>)
{
    type Error = hold::Error;
    fn retain<'a>(
        self,
        status: bool,
        frame: &'a mut Retained<'d>,
    ) -> Result<Option<Filled<'a, 'd>>, hold::Error> {
        if status && self.0.as_slice() == b"QUEUED" {
            return Ok(None);
        }
        let mut out = MaybeUninit::uninit();
        Ok(Some(frame.insert(
            sealed::retain(self.0, self.1, &mut out)?.into_inner(),
        )))
    }
}

impl<'s, 'd> Parsed<'s, 'd> {
    fn discard(&self, (frame, ends): Payload<'_, 's, '_>) {
        if let Some(data) = frame.occupied() {
            data.clear();
            drop(replace(ends, self.storage.tapes.chain()));
        }
    }

    pub(in crate::protocol::parser) fn publish<const ID: u8, I: Input<'d>>(
        &self,
        (port, bound): (
            &Port<'s, 'd, ID>,
            Option<(Slot<'_, 'd, ID>, Option<Access>)>,
        ),
        (frame, ends): Payload<'_, 's, 'd>,
        input: I,
        (token, state): (
            conn::Id<'d, route::KeyTag<ID>>,
            &mut ConnState<'_, 's, 'd, ID>,
        ),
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
                (Some(Access::Subscriber), Delivery::Reply) => {
                    break 'target Err(client::Failure::UnexpectedResponse);
                }
                (Some(Access::Subscriber), Delivery::Push) => Some(Cutoff::<ID>::EMPTY),
                (_, Delivery::Push) => break 'target Ok(None),
                (None, _) => None,
                (Some(_), _) => {
                    let Some(last) = state.frontier() else {
                        break 'target Err(client::Failure::ResponseFront(order::Front::Empty));
                    };
                    Some(last)
                }
            };
            let front = store::Push::new(port.responses.lane(conn.key), region);
            Ok(Some((conn, access, cutoff, front)))
        };
        let queued = matches!(self.root.tag(), Tag::Status)
            && matches!(&target, Ok(Some((_, _, _, front))) if matches!(front.tag(), Some(Some(_))));
        let stored = input.retain(queued, frame)?;
        let (failure, reason) = 'publication: {
            let (conn, access, cutoff, mut selected) = match target {
                Ok(Some(target)) => target,
                Ok(None) => {
                    self.discard((frame, ends));
                    return Ok(Poll::Ready(()));
                }
                Err(failure) => break 'publication (failure, protocol),
            };
            let result = match stored {
                Some(data) => selected.try_complete(Root(self, data, ends), cutoff),
                None => selected.ack(self.amount, cutoff),
            };
            let (depth, clear) = match result {
                Ok(done) => {
                    if self.delivery == Delivery::Subscribe && access == Some(Access::Subscribing) {
                        conn.subscribed();
                    }
                    done
                }
                Err(usage::InsertError::Backpressure { .. }) => return Ok(Poll::Pending),
                Err(usage::InsertError::Capacity { cause, .. }) => {
                    let reason = close::Reason::Capacity(close::Capacity::IngressRetention);
                    break 'publication (client::Failure::ResponseCapacity(cause), reason);
                }
                Err(usage::InsertError::Front { front, .. }) => match front {
                    order::Front::Empty if self.delivery == Delivery::Push => {
                        return Ok(Poll::Pending);
                    }
                    order::Front::Detached => {
                        self.discard((frame, ends));
                        selected.complete_at(cutoff)
                    }
                    _ => break 'publication (client::Failure::ResponseFront(front), protocol),
                },
            };
            if clear {
                state.clear_cutoff();
            }
            if let Some(access @ (Access::Shared | Access::Released)) = access
                && port::is_drained(depth, port.request_lane(conn.key), region)
            {
                conn.ready(port, access);
            }
            return Ok(Poll::Ready(()));
        };
        let rule = close::Directive::reconnect(reason);
        port.fail_reply(failure, token, rule, close, driver);
        self.discard((frame, ends));
        Ok(Poll::Ready(()))
    }
}
