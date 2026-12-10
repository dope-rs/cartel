use crate::{
    api,
    port::{self, Instance, ready::targets::Route, replies},
};
use dope::core::executor::task::{
    Fiber,
    context::{Context, Continue, PollCall},
    wait,
};
use o3::depot;
use std::{array, mem::MaybeUninit, pin::Pin, ptr, task::Poll};

type Node<'d> = depot::raw::Entry<replies::raw::Notice<'d>>;
type Queue<'d> = depot::raw::Links<replies::raw::Notice<'d>>;

pub(super) trait Query<'d> {
    type Output;
    fn queue<'q>(&self, queues: &'q [Queue<'d>; 2]) -> &'q Queue<'d>;
    fn rearm(self: Pin<&Self>, cx: &Context<'_, 'd>) -> wait::Registration;
    fn poll_due(&self, cx: &mut Context<'_, 'd>) -> Poll<()>;
    fn unwatch(self: Pin<&mut Self>) -> Option<Pin<&Self>>;
    fn submit(
        self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
        node: Pin<&Node<'d>>,
        queues: &[Queue<'d>; 2],
    ) -> Poll<Self::Output>;
    fn read(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output>;
    fn timeout(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output>;
}

impl<
    'port,
    'd,
    I: Instance,
    D: Route<'d, ID>,
    B: api::Wire<'d>,
    const ID: u8,
    X: port::raw::Read<'port, 'd>,
    K,
> Query<'d> for super::Single<'_, 'port, 'd, I, D, X, false, ID, B, K>
{
    type Output = Result<X::Output, crate::reply::Error<'d, ID>>;

    fn queue<'q>(&self, [ready, egress]: &'q [Queue<'d>; 2]) -> &'q Queue<'d> {
        if self.port.shared.signals.ready.contains(&self.waiter) {
            ready
        } else {
            egress
        }
    }

    fn rearm(self: Pin<&Self>, cx: &Context<'_, 'd>) -> wait::Registration {
        let waiter = self.project_ref().waiter;
        let state = waiter.registration();
        if state == wait::Registration::Active {
            waiter.rearm(cx);
        }
        state
    }

    fn poll_due(&self, cx: &mut Context<'_, 'd>) -> Poll<()> {
        // SAFETY: a pending admission or response owns its initialized alarm.
        self.port.deadline.poll(unsafe { self.state.armed() }, cx)
    }

    fn unwatch(mut self: Pin<&mut Self>) -> Option<Pin<&Self>> {
        let Some(mut active) = self.as_mut().project().state.received() else {
            return Some(self.into_ref());
        };
        // SAFETY: no loan from native dispatch overlaps this worker's task poll or destruction.
        if let Some(tag) = unsafe { active.parts().0.terminal.tag_mut() } {
            tag.unwatch();
        }
        None
    }

    fn submit(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
        node: Pin<&Node<'d>>,
        queues: &[Queue<'d>; 2],
    ) -> Poll<Self::Output> {
        let this = self.as_mut().project();
        let waiter = this.waiter.as_ref();
        let Poll::Ready(admitted) = Self::receive::<false>(this.state, this.port, cx, waiter)
        else {
            // SAFETY: this waiter joined its source FIFO and the stationary node is unlinked.
            unsafe { self.queue(queues).push_back(node) };
            return Poll::Pending;
        };
        let mut active = admitted?;
        let (entry, alarm) = active.parts();
        // SAFETY: this admission installed the tag and its alarm. Native dispatch cannot overlap
        // this poll. Each pins this entire operation and detaches the watch before either is dropped.
        let Some(tag) = (unsafe { entry.terminal.tag_mut() }) else {
            return active.read(cx);
        };
        use crate::port::replies::raw::Notice;
        unsafe { Notice::watch(tag, node, alarm) };
        Poll::Pending
    }

    fn read(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output> {
        // SAFETY: Each reads only the operation whose registered watch was published.
        unsafe { self.project().state.active() }.read(cx)
    }

    fn timeout(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output> {
        let this = self.project();
        Self::receive::<true>(this.state, this.port, cx, this.waiter.as_ref())
            .map(|admitted| admitted.and(Err(crate::Error::Closed.into())))
    }
}

#[pin_project::pin_project(project = EntryRef)]
enum Entry<F, T> {
    Running(#[pin] F),
    Done(T),
}

struct Slots<F, T, const N: usize> {
    entries: [MaybeUninit<Entry<F, T>>; N],
    head: usize,
    submitted: usize,
}

impl<F, T, const N: usize> Slots<F, T, N> {
    fn entry(self: Pin<&mut Self>, index: usize) -> Pin<&mut Entry<F, T>> {
        // SAFETY: callers select an initialized entry in [head, submitted). It never moves while running.
        unsafe {
            self.map_unchecked_mut(|this| this.entries.get_unchecked_mut(index).assume_init_mut())
        }
    }

    fn append(self: Pin<&mut Self>, value: T) {
        // SAFETY: Entry has at least T's size and alignment. Both callers end the old head lifetime
        // before writing its packed output, which ends before the next pinned entry.
        unsafe {
            let this = self.get_unchecked_mut();
            let packed = this.entries.as_mut_ptr().cast::<T>();
            packed.add(this.head).write(value);
            this.head += 1;
        }
    }

    fn finish(self: Pin<&mut Self>) -> array::IntoIter<T, N> {
        // SAFETY: all N outputs are compacted in order. Clearing both initialized ranges transfers
        // their ownership exactly once into the returned array, including the empty case.
        unsafe {
            let this = self.get_unchecked_mut();
            this.head = 0;
            this.submitted = 0;
            this.entries.as_ptr().cast::<[T; N]>().read().into_iter()
        }
    }
}

#[pin_project::pin_project(PinnedDrop)]
struct Each<'d, F: Query<'d>, T, Make, const N: usize> {
    #[pin]
    slots: Slots<F, T, N>,
    #[pin]
    notices: [MaybeUninit<Node<'d>>; N],
    #[pin]
    inbox: replies::raw::Inbox<'d>,
    parked: [Queue<'d>; 2],
    make: Make,
}

pub(super) fn collect<'d, F: Query<'d>, const N: usize>(
    make: impl FnMut(usize) -> F,
) -> impl Fiber<'d, Output = array::IntoIter<F::Output, N>> {
    Each::<_, _, _, N> {
        slots: Slots {
            entries: [const { MaybeUninit::uninit() }; N],
            head: 0,
            submitted: 0,
        },
        notices: [const { MaybeUninit::uninit() }; N],
        inbox: Default::default(),
        parked: [const { depot::raw::Links::new() }; 2],
        make,
    }
}

enum Event<'a, 'd> {
    Submit(Pin<&'a Node<'d>>),
    Reply,
    Timeout,
}

impl<'d, F: Query<'d>, M: FnMut(usize) -> F, const N: usize> Fiber<'d>
    for Each<'d, F, F::Output, M, N>
{
    type Output = array::IntoIter<F::Output, N>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (owner, cx) = call.into_parts();
        let mut this = owner.project();
        let mut first = true;
        let mut pending = this.parked.as_slice();
        this.inbox.wake.set(Some(cx.completion()));
        while this.slots.head < N {
            let head = this.slots.head;
            if !first && let Continue::Exhausted = cx.try_continue() {
                return Poll::Pending;
            }
            first = false;
            let index_of = |node: Pin<&Node<'d>>| {
                // SAFETY: all three FIFOs only contain nodes from this nonzero-sized stationary array.
                unsafe {
                    ptr::from_ref(node.get_ref()).offset_from_unsigned(this.notices.as_ptr().cast())
                }
            };
            let (index, event) = if let Some(node) = this.inbox.ready.front() {
                let index = index_of(node);
                let late = node.value().is_late();
                // SAFETY: this exact native completion is at the front of the batch inbox.
                unsafe { this.inbox.ready.remove(node) };
                (index, if late { Event::Timeout } else { Event::Reply })
            } else if let Some(retry) = loop {
                let Some((queue, rest)) = pending.split_first() else {
                    break None;
                };
                if let Some(node) = queue.front() {
                    let index = index_of(node);
                    if let EntryRef::Running(query) = this.slots.as_mut().entry(index).project()
                        && query.as_ref().rearm(cx) == wait::Registration::Vacant
                    {
                        // SAFETY: this node is the front of the selected admission FIFO.
                        unsafe { queue.remove(node) };
                        break Some((index, Event::Submit(node)));
                    }
                }
                pending = rest;
            } {
                retry
            } else if this.slots.submitted < N {
                let index = this.slots.submitted;
                // SAFETY: these are the first vacant node and slot. Both stay pinned until completion.
                use crate::port::replies::raw::Notice;
                let node = unsafe {
                    let notice = &mut this.notices.as_mut().get_unchecked_mut()[index];
                    let node = notice.write(Notice::node(this.inbox.as_ref()));
                    let slots = this.slots.as_mut().get_unchecked_mut();
                    slots.entries[index].write(Entry::Running((this.make)(index)));
                    slots.submitted = index + 1;
                    Pin::new_unchecked(&*node)
                };
                (index, Event::Submit(node))
            } else {
                match this.slots.as_mut().entry(head).project() {
                    EntryRef::Done(value) => {
                        // SAFETY: this completed head transfers its output into the packed prefix.
                        let value = unsafe { ptr::read(value) };
                        this.slots.as_mut().append(value);
                        continue;
                    }
                    EntryRef::Running(query) => {
                        if query.poll_due(cx).is_pending() {
                            return Poll::Pending;
                        }
                        if let Some(waiting) = query.unwatch() {
                            // SAFETY: the scanned FIFOs have no vacant prefix. This head's active
                            // waiter identifies the FIFO that still owns its stationary node.
                            let queue = waiting.queue(this.parked);
                            unsafe {
                                let node = this.notices[head].assume_init_ref();
                                queue.remove(Pin::new_unchecked(node));
                            }
                        }
                        pending = this.parked.as_slice();
                    }
                }
                (head, Event::Timeout)
            };
            let mut slot = this.slots.as_mut().entry(index);
            let EntryRef::Running(mut query) = slot.as_mut().project() else {
                continue;
            };
            let poll = match event {
                Event::Submit(node) => query.as_mut().submit(cx, node, this.parked),
                Event::Reply => query.as_mut().read(cx),
                Event::Timeout => query.as_mut().timeout(cx),
            };
            match poll {
                Poll::Ready(value) if index == head => {
                    // SAFETY: the completed head stays pinned until it is dropped here.
                    unsafe { ptr::drop_in_place(slot.get_unchecked_mut()) };
                    this.slots.as_mut().append(value);
                }
                Poll::Ready(value) => slot.set(Entry::Done(value)),
                Poll::Pending => {}
            }
        }
        Poll::Ready(this.slots.finish())
    }
}

#[pin_project::pinned_drop]
impl<'d, F: Query<'d>, T, M, const N: usize> PinnedDrop for Each<'d, F, T, M, N> {
    fn drop(self: Pin<&mut Self>) {
        let mut this = self.project();
        if this.slots.submitted == 0 {
            return;
        }
        // SAFETY: the packed outputs precede the pinned suffix. Every local notice outlives both.
        unsafe {
            let slots = this.slots.as_mut().get_unchecked_mut();
            let packed = slots.entries.as_mut_ptr().cast::<T>();
            ptr::slice_from_raw_parts_mut(packed, slots.head).drop_in_place();
        }
        for index in this.slots.head..this.slots.submitted {
            let mut slot = this.slots.as_mut().entry(index);
            if let EntryRef::Running(query) = slot.as_mut().project() {
                let _ = query.unwatch();
            }
            // SAFETY: after detaching any native watch, retire this pinned entry in place.
            unsafe { ptr::drop_in_place(slot.get_unchecked_mut()) };
        }
        for queue in this.parked.iter().chain([&this.inbox.ready]) {
            while let Some(node) = queue.front() {
                // SAFETY: these local lists still own all of their stationary nodes.
                unsafe { queue.remove(node) };
            }
        }
    }
}
