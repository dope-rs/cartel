use crate::reply;
use dope::core::driver;
use dope_fiber::{
    task::wait::Capacity,
    task::{context::Context, wait},
};
use o3::alloc::Error;
use o3::base::cell::region;
use o3::buffer::{
    resident,
    storage::{alloc, text::Fields},
};
use o3::depot::queue::ring;
use std::{cell, num::NonZero, pin};

struct Buffer<'d> {
    items: ring::Fifo<reply::Notice<'d>>,
    capacity: usize,
    free: usize,
}

pub(crate) struct Queue<'d> {
    buffer: region::Value<region::Identity<'d>, Buffer<'d>>,
    dropped: cell::Cell<u64>,
    pub(in crate::port) waiters: wait::Notifier<'d>,
}

impl<'d> Queue<'d> {
    pub(in crate::port) fn try_new(
        driver: driver::Reference<'d>,
        items: NonZero<u32>,
        bytes: usize,
        waiters: Capacity,
        proof: region::Identity<'d>,
    ) -> Result<Self, Error> {
        Ok(Self {
            buffer: proof.bind(Buffer {
                items: ring::Fifo::try_with(items, None)?,
                capacity: bytes,
                free: bytes,
            }),
            dropped: cell::Cell::new(0),
            waiters: wait::Notifier::new(driver, waiters),
        })
    }

    pub(crate) fn pop(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<crate::reply::Notice<'d>> {
        let buffer = token.borrow_mut(&self.buffer);
        let notice = buffer.items.pop_front()?;
        buffer.free += notice.bytes();
        Some(notice)
    }

    pub(crate) fn try_push(
        &self,
        fields: Fields<'_, 2>,
        pid: u32,
        budget: &resident::Budget<'d>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), crate::Error> {
        let bytes = fields.len() as usize;
        let buffer = token.borrow_mut(&self.buffer);
        if bytes > buffer.capacity {
            return self.try_drop();
        }
        let notice = match fields.try_join(*budget, pid) {
            Ok(body) => reply::Notice(body),
            Err(error) => {
                self.try_drop()?;
                return match error {
                    alloc::Error::Budget(_) => Ok(()),
                    alloc::Error::Allocation(error) => Err(crate::Error::StorageExhausted(error)),
                };
            }
        };
        let vacancy = if bytes <= buffer.free
            && let Some(vacancy) = buffer.items.vacant()
        {
            vacancy
        } else {
            loop {
                let Some(front) = buffer.items.front_entry() else {
                    unreachable!("notice")
                };
                let (prior, vacancy) = front.take();
                buffer.free += prior.bytes();
                drop(prior);
                self.try_drop()?;
                if bytes <= buffer.free {
                    break vacancy;
                }
            }
        };
        buffer.free -= bytes;
        vacancy.push_back(notice);
        self.waiters.notify();
        Ok(())
    }

    fn try_drop(&self) -> Result<(), crate::Error> {
        let count = self
            .dropped
            .get()
            .checked_add(1)
            .ok_or(crate::Error::NotificationDropOverflow)?;
        self.dropped.set(count);
        Ok(())
    }

    pub(crate) fn dropped(&self) -> u64 {
        self.dropped.get()
    }

    pub(crate) fn try_register<'target>(
        &'target self,
        waiter: pin::Pin<&wait::Waiter<'target, 'd>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), wait::Error<'d>> {
        self.waiters.try_register(waiter, context)
    }
}
