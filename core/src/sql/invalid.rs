use o3::proof::outcome;

/// why columns cannot stand in one model
#[derive(Debug)]
pub enum Invalid {
    Width(usize),
    Repeat { field: usize, column: usize },
    Overflow(outcome::Overload<usize, usize>),
}
