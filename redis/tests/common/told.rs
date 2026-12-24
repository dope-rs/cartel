use dope_manifold::log;
use std::{cell, fmt};

thread_local! {
    static LINES: cell::RefCell<Vec<String>> = const { cell::RefCell::new(Vec::new()) };
}

pub enum Told {}

impl Told {
    pub fn take() -> Vec<String> {
        LINES.take()
    }

    fn keep(text: fmt::Arguments<'_>) {
        LINES.with_borrow_mut(|lines| lines.push(text.to_string()));
    }
}

impl log::Log for Told {
    fn error(text: fmt::Arguments<'_>) {
        Self::keep(text);
    }

    fn warn(text: fmt::Arguments<'_>) {
        Self::keep(text);
    }

    fn info(text: fmt::Arguments<'_>) {
        Self::keep(text);
    }
}
