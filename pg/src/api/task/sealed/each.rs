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
use std::{
    array,
    mem::MaybeUninit,
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

type Node<'d> = depot::raw::Entry<replies::raw::Notice<'d>>;

#[derive(Clone, Copy)]
pub(super) enum Park {
    Ready,
    Egress,
}

pub(super) trait Query<'d> {
    type Output;
    fn parked(&self) -> Option<Park>;
    fn rearm(self: Pin<&Self>, source: Park, cx: &Context<'_, 'd>) -> wait::Registration;
    fn poll_due(&self, cx: &mut Context<'_, 'd>) -> Poll<()>;
    fn unwatch(self: Pin<&mut Self>);
    fn submit(
        self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
        node: Pin<&Node<'d>>,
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

    fn parked(&self) -> Option<Park> {
        matches!(self.phase, super::Phase::Encoded).then(|| {
            if self.port.shared.signals.ready.contains(&self.waiter) {
                Park::Ready
            } else {
                Park::Egress
            }
        })
    }

    fn rearm(self: Pin<&Self>, source: Park, cx: &Context<'_, 'd>) -> wait::Registration {
        let this = self.project_ref();
        if this.waiter.registration() == wait::Registration::Vacant {
            return wait::Registration::Vacant;
        }
        let signals = &this.port.shared.signals;
        let notifier = match source {
            Park::Ready => &signals.ready,
            Park::Egress => &signals.egress,
        };
        if notifier.try_register(this.waiter, cx).is_err() {
            unreachable!("waiter")
        }
        wait::Registration::Active
    }

    fn poll_due(&self, cx: &mut Context<'_, 'd>) -> Poll<()> {
        // SAFETY: a pending admission or response owns its initialized alarm.
        self.port
            .deadline
            .poll(unsafe { self.alarm.assume_init_ref() }, cx)
    }

    fn unwatch(self: Pin<&mut Self>) {
        if matches!(self.phase, super::Phase::Receiving) {
            let this = self.project();
            let active = unsafe { &mut *this.value.active.receiving };
            // SAFETY: no loan from native dispatch overlaps this worker's task poll or destruction.
            if let Some(tag) = unsafe { active.terminal.tag_mut() } {
                tag.unwatch();
            }
        }
    }

    fn submit(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_, 'd>,
        node: Pin<&Node<'d>>,
    ) -> Poll<Self::Output> {
        ready!(self.as_mut().receive::<false>(cx))?;
        let this = self.project();
        let active = unsafe { &mut *this.value.active.receiving };
        // SAFETY: this admission installed the tag and its alarm. Native dispatch cannot overlap
        // this poll. Each pins this entire operation and detaches the watch before either is dropped.
        unsafe {
            let Some(tag) = active.terminal.tag_mut() else {
                unreachable!("order")
            };
            use crate::port::replies::raw::Notice;
            tag.watch(Notice::bind(node, this.alarm.assume_init_ref()));
        }
        Poll::Pending
    }

    fn read(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output> {
        let this = self.project();
        let active = unsafe { &mut *this.value.active.receiving };
        // SAFETY: this operation registered exactly X's shape and owns the terminal until Ready.
        let result = ready!(unsafe { X::read(&mut active.terminal, cx) });
        *this.phase = super::Phase::Empty;
        unsafe { this.alarm.assume_init_drop() };
        Poll::Ready(result)
    }

    fn timeout(self: Pin<&mut Self>, cx: &mut Context<'_, 'd>) -> Poll<Self::Output> {
        match self.receive::<true>(cx) {
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            _ => unreachable!("deadline"),
        }
    }
}

#[pin_project::pin_project(project = EntryRef)]
enum Entry<F, T> {
    Running(#[pin] F, Option<Park>),
    Done(T),
}

struct Slots<F, T, const N: usize> {
    entries: MaybeUninit<[Entry<F, T>; N]>,
    head: usize,
    submitted: usize,
}

impl<F, T, const N: usize> Slots<F, T, N> {
    fn push(self: Pin<&mut Self>, query: F) {
        // SAFETY: submitted is the first vacant slot and the caller has established submitted < N.
        let this = unsafe { self.get_unchecked_mut() };
        unsafe {
            this.entries
                .as_mut_ptr()
                .cast::<Entry<F, T>>()
                .add(this.submitted)
                .write(Entry::Running(query, None))
        };
        this.submitted += 1;
    }

    fn entry(self: Pin<&mut Self>, index: usize) -> Pin<&mut Entry<F, T>> {
        // SAFETY: callers select an initialized entry in [head, submitted). It never moves while running.
        unsafe {
            self.map_unchecked_mut(|this| {
                &mut *this.entries.as_mut_ptr().cast::<Entry<F, T>>().add(index)
            })
        }
    }

    fn complete(mut self: Pin<&mut Self>, index: usize, value: T) {
        if index != self.head {
            self.entry(index).set(Entry::Done(value));
            return;
        }
        // SAFETY: this completed future is still pinned in its original slot until dropped here.
        unsafe { ptr::drop_in_place(self.as_mut().entry(index).get_unchecked_mut()) };
        self.append(value);
    }

    fn append(self: Pin<&mut Self>, value: T) {
        // SAFETY: Entry has at least T's size and alignment. Both callers end the old head lifetime
        // before writing its packed output, which ends before the next pinned entry.
        let this = unsafe { self.get_unchecked_mut() };
        unsafe {
            this.entries
                .as_mut_ptr()
                .cast::<T>()
                .add(this.head)
                .write(value)
        };
        this.head += 1;
    }

    fn finish(self: Pin<&mut Self>) -> array::IntoIter<T, N> {
        // SAFETY: all N outputs are compacted in order. Clearing both initialized ranges transfers
        // their ownership exactly once into the returned array, including the empty case.
        let this = unsafe { self.get_unchecked_mut() };
        this.head = 0;
        this.submitted = 0;
        unsafe { this.entries.as_ptr().cast::<[T; N]>().read() }.into_iter()
    }
}

impl<F, T, const N: usize> Drop for Slots<F, T, N> {
    fn drop(&mut self) {
        let base = self.entries.as_mut_ptr();
        // SAFETY: the packed T prefix and the remaining Entry suffix are initialized and disjoint.
        // Each has already detached all native and local links.
        unsafe {
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(base.cast::<T>(), self.head));
            let tail = base.cast::<Entry<F, T>>().add(self.head);
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(
                tail,
                self.submitted - self.head,
            ));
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
    parked: [depot::raw::Links<replies::raw::Notice<'d>>; 2],
    make: Make,
}

pub(super) fn collect<'d, F: Query<'d>, const N: usize>(
    make: impl FnMut(usize) -> F,
) -> impl Fiber<'d, Output = array::IntoIter<F::Output, N>> {
    Each::<_, _, _, N> {
        slots: Slots {
            entries: MaybeUninit::uninit(),
            head: 0,
            submitted: 0,
        },
        notices: [const { MaybeUninit::uninit() }; N],
        inbox: Default::default(),
        parked: [const { depot::raw::Links::new() }; 2],
        make,
    }
}

enum Event {
    Submit,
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
        this.inbox.wake.set(Some(cx.completion()));
        while this.slots.head < N {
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
            } else if let Some(index) = [Park::Ready, Park::Egress].into_iter().find_map(|source| {
                let index = index_of(this.parked[source as usize].front()?);
                let entry = this.slots.as_mut().entry(index);
                let EntryRef::Running(query, _) = entry.project() else {
                    unreachable!("waiter")
                };
                (query.as_ref().rearm(source, cx) == wait::Registration::Vacant).then_some(index)
            }) {
                (index, Event::Submit)
            } else if this.slots.submitted < N {
                let index = this.slots.submitted;
                // SAFETY: this never-initialized node is written once, before its first publication.
                use crate::port::replies::raw::Notice;
                unsafe {
                    this.notices.as_mut().get_unchecked_mut()[index]
                        .write(Notice::node(this.inbox.as_ref()))
                };
                this.slots.as_mut().push((this.make)(index));
                (index, Event::Submit)
            } else {
                let head = this.slots.head;
                match this.slots.as_mut().entry(head).project() {
                    EntryRef::Done(value) => {
                        // SAFETY: this completed head transfers its output into the packed prefix.
                        let value = unsafe { ptr::read(value) };
                        this.slots.as_mut().append(value);
                        continue;
                    }
                    EntryRef::Running(query, _) => {
                        if query.poll_due(cx).is_pending() {
                            return Poll::Pending;
                        }
                        query.unwatch();
                    }
                }
                (head, Event::Timeout)
            };
            let mut slot = this.slots.as_mut().entry(index);
            let EntryRef::Running(mut query, parked) = slot.as_mut().project() else {
                unreachable!("query")
            };
            // SAFETY: this submitted index names its initialized stationary node for the entire poll.
            let node = unsafe { Pin::new_unchecked(this.notices[index].assume_init_ref()) };
            if let Some(source) = parked.take() {
                // SAFETY: this member still belongs to its recorded local admission FIFO.
                unsafe { this.parked[source as usize].remove(node) };
            }
            let poll = match event {
                Event::Submit => query.as_mut().submit(cx, node),
                Event::Reply => query.as_mut().read(cx),
                Event::Timeout => query.as_mut().timeout(cx),
            };
            match poll {
                Poll::Ready(value) => this.slots.as_mut().complete(index, value),
                Poll::Pending => {
                    if let Some(source) = query.parked() {
                        *parked = Some(source);
                        // SAFETY: a parked query has no native watch and its pinned link is vacant.
                        unsafe { this.parked[source as usize].push_back(node) };
                    }
                }
            }
        }
        Poll::Ready(this.slots.finish())
    }
}

#[pin_project::pinned_drop]
impl<'d, F: Query<'d>, T, M, const N: usize> PinnedDrop for Each<'d, F, T, M, N> {
    fn drop(self: Pin<&mut Self>) {
        let mut this = self.project();
        for index in this.slots.head..this.slots.submitted {
            if let EntryRef::Running(query, _) = this.slots.as_mut().entry(index).project() {
                query.unwatch();
            }
        }
        for queue in this.parked.iter().chain([&this.inbox.ready]) {
            while let Some(node) = queue.front() {
                // SAFETY: these local lists still own all of their stationary nodes.
                unsafe { queue.remove(node) };
            }
        }
    }
}
