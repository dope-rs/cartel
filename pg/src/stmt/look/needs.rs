/// of each column that must not be NULL: where it stands, its table, its number there
#[derive(Default)]
pub(crate) struct Needs {
    pub(crate) columns: Vec<i16>,
    pub(crate) tables: Vec<i64>,
    pub(crate) numbers: Vec<i16>,
}
