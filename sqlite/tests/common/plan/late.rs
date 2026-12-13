use crate::common::{Probe as _, Yield};
use dope_core::executor;
use dope_fiber::{
    fiber_fn,
    task::{Fiber, Task, context::PollCall},
};
use dope_test::turn;
use std::{cell, convert::Infallible, mem, pin, task::Poll};

use cartel_sqlite::Entry;

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    const USER_NAME: Entry = crate::common::database::NAME_BY_ID;
    const ROWS_OVER_LIMIT: Entry = Entry::new(
        "WITH RECURSIVE n(x) AS (
        VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 1025
    ) SELECT x FROM n",
        0,
        1,
    );
}

#[fiber_fn('d)]
pub(crate) async fn leak_scan<'d>(txn: &mut cartel_sqlite::Transaction<'_, 'd, Db>) {
    Yield::new().await;
    let scan = Db::ROWS_OVER_LIMIT.run::<cartel_sqlite::Value<i64>, _>(txn, (), ());
    let mut task = Task::new(scan);
    assert!(
        turn::TEST
            .poll_once(pin::Pin::new(&mut task))
            .await
            .is_none()
    );
    mem::forget(task);
}

pub struct Held<'a, F>(pub &'a cell::Cell<Option<F>>);

impl<F> Drop for Held<'_, F> {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

impl<F> executor::Observer<'_> for Held<'_, F> {
    type Scope = Infallible;
}

pub struct Wait;

impl<'d> Fiber<'d> for Wait {
    type Output = ();

    fn poll(_: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        Poll::Pending
    }
}
