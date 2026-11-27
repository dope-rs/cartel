use std::{cell, mem, ops, pin};

use cartel_sqlite::{Connection, Error, Installed};
use dope_core::driver::settings;
use dope_core::{
    executor::{self, session},
    topology::lending,
};
use dope_fiber::abi::{Pending, Task};
use dope_test::fibers;

use crate::common::database::IntegrationDatabase;

#[derive(Debug)]
pub enum Failure {
    Missing,
    Run(fibers::Run),
}

pub struct Held<'app, 'local: 'app, 'd: 'local> {
    conn: cell::RefCell<Option<Connection<'app, 'local, 'd, IntegrationDatabase>>>,
    pending: cell::RefCell<Option<Box<dyn FnOnce() + 'app>>>,
}

impl<'app, 'local: 'app, 'd: 'local> executor::raw::Layout<'d> for Held<'app, 'local, 'd> {
    type Scope = std::convert::Infallible;
    type ParkPlan = ();
}

// SAFETY: these ordinary fields own no routes or lifecycle delegates. The pinned
// pending task remains owned until this dependent application is destroyed.
unsafe impl<'app, 'local: 'app, 'd: 'local> executor::raw::App<'d> for Held<'app, 'local, 'd> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
}

impl<'app, 'local: 'app, 'd: 'local> Held<'app, 'local, 'd> {
    pub fn new(conn: Connection<'app, 'local, 'd, IntegrationDatabase>) -> Self {
        Self {
            conn: cell::RefCell::new(Some(conn)),
            pending: cell::RefCell::new(None),
        }
    }
}

pub fn run<'app, 'run, 'local: 'app, 'life: 'run, 'd: 'local + 'life, Q: executor::Startup>(
    entered: &'app cell::Cell<bool>,
    mut app: session::App<
        'run,
        'life,
        'd,
        lending::raw::Bound<
            'app,
            'd,
            Installed<'local, 'd, IntegrationDatabase>,
            Held<'app, 'local, 'd>,
        >,
        impl dope_core::io::Report,
        Q,
    >,
) -> Result<(), Failure>
where
    'app: 'run,
{
    let mut conn = app
        .inspect()
        .tail()
        .conn
        .borrow_mut()
        .take()
        .ok_or(Failure::Missing)?;
    let waiting = dope_fiber::fiber!('_ => async move {
        let mut tx = conn.transaction().await?;
        fibers::Yield::new().await;
        let seen = cell::Cell::new(false);
        let scan = IntegrationDatabase::ROWS_OVER_LIMIT.stream::<i64, _>(&mut tx, (), |_| {
            seen.set(true);
            ops::ControlFlow::Continue(())
        });
        let mut task = Task::new(scan);
        assert!(fibers::TEST.poll_once(pin::Pin::new(&mut task)).await.is_none());
        assert!(seen.get());
        mem::forget(task);
        entered.set(true);
        Pending::<()>::new().await;
        drop(tx);
        Ok::<(), Error>(())
    });
    let mut task = Box::pin(Task::new(waiting));
    let pending = &mut task;
    fibers::TEST
        .try_run(
            &mut app,
            dope_fiber::fiber!('_ => async move {
                while !entered.get() {
                    assert!(fibers::TEST.poll_once(pending.as_mut()).await.is_none());
                }
            }),
        )
        .map_err(Failure::Run)?;
    assert!(
        app.inspect()
            .tail()
            .pending
            .replace(Some(Box::new(move || drop(task))))
            .is_none()
    );
    Ok(())
}
