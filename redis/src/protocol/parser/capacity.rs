use std::{mem, num};

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Capacity {
    nodes: u32,
    connections: usize,
    lanes: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Lanes { connections: usize, values: usize },
    Total { lanes: usize, retained: usize },
    Above { actual: usize, maximum: usize },
}

impl Capacity {
    pub(crate) fn try_with(
        conns: usize,
        active: usize,
        frame: num::NonZero<usize>,
        retained: usize,
        entries: usize,
    ) -> Result<Self, Error> {
        let values = frame.get();
        let lanes = active.checked_mul(values).ok_or(Error::Lanes {
            connections: active,
            values,
        })?;
        let total = lanes
            .checked_add(retained)
            .ok_or(Error::Total { lanes, retained })?;
        let maximum = u32::MAX as usize;
        if total > maximum {
            return Err(Error::Above {
                actual: total,
                maximum,
            });
        }
        let roots = retained.div_ceil(values);
        let retained_nodes = if entries < roots {
            entries * (values - 1)
        } else {
            retained - roots
        };
        let nodes = lanes - active + retained_nodes;
        Ok(Self {
            nodes: nodes as u32,
            connections: conns,
            lanes: active,
        })
    }

    pub(crate) const fn get(self) -> usize {
        self.nodes as usize
    }

    pub(crate) const fn connections(self) -> usize {
        self.connections
    }

    pub(crate) const fn lanes(self) -> usize {
        self.lanes
    }
}

const _: [(); 24] = [(); mem::size_of::<Capacity>()];
