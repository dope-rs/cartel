use o3::buffer::storage::Shared;
use crate::{protocol::parser::storage, value};
use o3::buffer::resident;

pub mod raw;

pub type Stored<'s, 'd> = value::Event<Shared<resident::State<'d>>, Array<'s, 'd>>;

pub struct Array<'s, 'd> {
    frame: Shared<resident::State<'d>>,
    nodes: storage::Tape<'s>,
    len: u32,
}

impl Array<'_, '_> {
    pub fn len(&self) -> usize {
        self.len as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn node_count(&self) -> u32 {
        self.nodes.len
    }
}

const _: [(); 2 * std::mem::size_of::<usize>()] =
    [(); std::mem::size_of::<raw::Reader<'_, '_, '_>>()];
