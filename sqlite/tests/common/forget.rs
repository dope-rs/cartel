use crate::common;
use cartel_sqlite::{Budget, Busy, Cache, Entry, Limits, Memory, Progress, Results, Scan, Work};
use dope_core::driver::schedule;
use dope_core::executor::boot;
use std::{mem, num::NonZero, time::Duration};

pub const COMMANDS: &[&str] =
    &["CREATE TABLE IF NOT EXISTS payloads (data BLOB NOT NULL)"; schedule::LIMIT];

pub const INSTALLED_COMMANDS: &[&str] = &["CREATE TABLE payloads (data BLOB NOT NULL)"];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    const CHECK: Entry = Entry::new("SELECT 1", 0, 1);
}

pub const LIMITS: Limits = Limits {
    scan: Scan {
        rows: 1,
        row_bytes: 128 << 10,
    },
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::<u64>::MIN.saturating_add(999)),
        busy: Busy {
            window: Duration::from_millis(10),
            retries: NonZero::<u32>::MIN.saturating_add(7),
            ..common::LIMITS.work.call.busy
        },
    }),
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 1,
        bytes: 128 << 10,
    },
    statement_bytes: 64 << 10,
    cache: Cache {
        main_bytes: 1 << 10,
        temporary_bytes: 1 << 10,
    },
    lookaside: common::lookaside(NonZero::<u16>::MIN.saturating_add(31)),
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Pending,
    Installed,
}

pub struct Forgotten<R> {
    pub root: R,
    pub stage: Stage,
}

#[derive(Debug)]
pub enum Error<E> {
    Forgotten(Stage),
    Open(E),
}

impl<'d, R, A, E> boot::Root<'d> for Forgotten<R>
where
    R: boot::Root<'d, Output = Result<A, E>>,
{
    type Output = Result<A, Error<E>>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        match self.root.poll(context) {
            boot::Poll::Pending(root) => match self.stage {
                Stage::Pending => {
                    mem::forget(root);
                    boot::Poll::Ready(Err(Error::Forgotten(Stage::Pending)))
                }
                Stage::Installed => boot::Poll::Pending(Self {
                    root,
                    stage: self.stage,
                }),
            },
            boot::Poll::Ready(Err(error)) => boot::Poll::Ready(Err(Error::Open(error))),
            boot::Poll::Ready(Ok(app)) => {
                mem::forget(app);
                boot::Poll::Ready(Err(Error::Forgotten(Stage::Installed)))
            }
        }
    }
}
