use dope_core::executor::task::{Fiber, context::PollCall};
use dope_core::{driver::settings, executor};
use std::{cell, convert::Infallible, pin, task::Poll};

pub struct Held<F> {
    pub task: cell::RefCell<Option<pin::Pin<Box<F>>>>,
}

impl<F> Held<F> {
    pub fn new(task: pin::Pin<Box<F>>) -> Self {
        Self {
            task: cell::RefCell::new(Some(task)),
        }
    }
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
