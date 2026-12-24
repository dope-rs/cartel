use crate::defaults;

pub trait Catalog: 'static {
    const MOST: u32 = defaults::ANSWER;
    const LISTS: &'static [&'static [crate::Stmt]];

    fn read(index: usize, count: u64, rows: &[u8]) -> Result<(), crate::Error>;
}
