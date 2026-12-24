use std::{cell, rc};

#[derive(Clone, Default)]
pub(crate) struct Marks(rc::Rc<[cell::Cell<u64>]>);

impl Marks {
    pub(crate) fn new(count: usize, is_set: bool) -> Self {
        let marks = Self(vec![cell::Cell::new(0); count.div_ceil(64)].into());
        if is_set {
            for index in 0..count {
                marks.set(index as u16, true);
            }
        }
        marks
    }

    pub(super) fn is_set(&self, index: u16) -> bool {
        let at = usize::from(index);
        match self.0.get(at / 64) {
            Some(word) => word.get() >> (at % 64) & 1 != 0,
            None => false,
        }
    }

    pub(super) fn set(&self, index: u16, is_set: bool) {
        let at = usize::from(index);
        if let Some(word) = self.0.get(at / 64) {
            let bit = 1 << (at % 64);
            word.set(if is_set {
                word.get() | bit
            } else {
                word.get() & !bit
            });
        }
    }
}
