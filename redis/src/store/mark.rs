use std::{cell, rc};

/// no text in UTF-8 begins with it
const FIRST: u8 = 0xff;

/// the name of one load
#[derive(Clone, Copy)]
pub(crate) struct Sign([u8; 17]);

impl AsRef<[u8]> for Sign {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// a load is under way: it stands in the key's place, and only he who names it may fill it
pub struct Mark {
    pub(crate) key: rc::Rc<[u8]>,
    pub(crate) sign: Sign,
}

impl Mark {
    pub(crate) fn read(bytes: &[u8]) -> Option<Sign> {
        match <[u8; 17]>::try_from(bytes) {
            Ok(sign @ [FIRST, ..]) => Some(Sign(sign)),
            _ => None,
        }
    }
}

/// signs that no other cache makes
pub(super) struct Signs {
    own: u64,
    count: cell::Cell<u64>,
}

impl Signs {
    pub(super) fn open() -> Option<Self> {
        use dope_sys::System;
        let mut own = [0; _];
        System::fill(&mut own).ok()?;
        Some(Self {
            own: u64::from_ne_bytes(own),
            count: cell::Cell::new(0),
        })
    }

    pub(super) fn next(&self) -> Sign {
        let count = self.count.get();
        self.count.set(count.wrapping_add(1));
        let own = u128::from(self.own) << 64 | u128::from(count);
        let mut sign = [FIRST; 17];
        sign[1..].copy_from_slice(&own.to_ne_bytes());
        Sign(sign)
    }
}
