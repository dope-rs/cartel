use crate::conn::link;
use dope_fiber::mutex;
use o3::claim;
use std::{cell, rc};

type Guard = mutex::Guard<Box<link::Link>>;

/// where the connection of a transaction lies between two of its statements
#[derive(Clone, Default)]
pub(crate) struct Home(rc::Rc<cell::Cell<Option<Guard>>>);

impl Home {
    /// for one statement
    pub(crate) fn lend(&self) -> Option<Hand> {
        Some(Hand::arm(self.0.take()?, Back))
    }

    /// for good: the transaction ends
    pub(crate) fn take(&self) -> Option<Guard> {
        self.0.take()
    }
}

/// the connection of a statement, which gives it back at its end
pub(crate) type Hand = claim::Bond<Guard, Back>;

pub(crate) struct Back;

impl claim::Annul<Guard> for Back {
    /// home, but the last one who knows that home undoes the transaction
    fn annul(self, mut link: Guard) {
        if rc::Rc::strong_count(&link.home.0) == 1 {
            let _ = link.tx.undo();
        } else {
            let home = link.home.clone();
            home.0.set(Some(link));
        }
    }
}
