use dope_core::executor::task::{Fiber, Task, context::PollCall};
use dope_core::{driver::settings, executor};
use dope_fiber::{dope, fiber_fn};
use dope_test::fibers;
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
pub(crate) async fn leak_scan<'d>(tx: &mut cartel_sqlite::Transaction<'_, 'd, Db>) {
    fibers::Yield::new().await;
    let scan = Db::ROWS_OVER_LIMIT.run::<cartel_sqlite::Value<i64>, _>(tx, (), ());
    let mut task = Task::new(scan);
    assert!(
        fibers::TEST
            .poll_once(pin::Pin::new(&mut task))
            .await
            .is_none()
    );
    mem::forget(task);
}

pub struct Held<F> {
    pub task: cell::Cell<Option<F>>,
}

impl<'d, F> executor::raw::Layout<'d> for Held<F> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: the dependent application owns its pinned task until its own destruction;
// it declares no routes or lifecycle delegates.
unsafe impl<'d, F> executor::raw::App<'d> for Held<F> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
}

pub struct Wait;

impl<'d> Fiber<'d> for Wait {
    type Output = ();

    fn poll(_: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        Poll::Pending
    }
}
