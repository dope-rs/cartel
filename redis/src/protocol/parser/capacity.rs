use crate::protocol::parser::limit;
use std::mem;

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Capacity {
    nodes: u32,
    connections: u32,
    lanes: u32,
    frame: limit::Bound<limit::Frame>,
    values: limit::Bound<limit::Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Above { actual: usize, maximum: usize },
}

impl Capacity {
    pub(crate) fn try_with(
        conns: u32,
        active: u32,
        frame: limit::Bound<limit::Frame>,
        values: limit::Bound<limit::Value>,
        retained: u32,
        entries: u32,
    ) -> Result<Self, Error> {
        let width = values.get();
        let lanes = active as usize * width;
        let retained = retained as usize;
        let entries = entries as usize;
        let total = lanes + retained;
        let maximum = u32::MAX as usize;
        if total > maximum {
            return Err(Error::Above {
                actual: total,
                maximum,
            });
        }
        let roots = retained.div_ceil(width);
        let held = if entries < roots {
            entries * (width - 1)
        } else {
            retained - roots
        };
        let nodes = lanes - active as usize + held;
        Ok(Self {
            nodes: nodes as u32,
            connections: conns,
            lanes: active,
            frame,
            values,
        })
    }

    pub(crate) const fn frame(self) -> limit::Bound<limit::Frame> {
        self.frame
    }

    pub(crate) const fn values(self) -> limit::Bound<limit::Value> {
        self.values
    }

    pub(crate) const fn get(self) -> usize {
        self.nodes as usize
    }

    pub(crate) const fn connections(self) -> usize {
        self.connections as usize
    }

    pub(crate) const fn lanes(self) -> usize {
        self.lanes as usize
    }
}

const _: () = {
    assert!(usize::BITS >= 2 * u32::BITS);
    assert!(mem::size_of::<Capacity>() == 20);
};
