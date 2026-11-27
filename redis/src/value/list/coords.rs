use crate::{client::GeoCoord, protocol::parser::storage};
use cartel_core::reply::retain;

pub use crate::protocol::parser::storage::CoordinateIter as Iter;

/// Optional coordinates retaining a validated parser tape and its value credits.
pub struct Coordinates<'s, 'arena, 'region> {
    pub(crate) coordinates: storage::Region<'s, storage::Coordinate>,
    pub(crate) _values: Option<retain::Values<'arena, 'region>>,
}

impl<'s, 'arena, 'region> Coordinates<'s, 'arena, 'region> {
    pub fn len(&self) -> usize {
        self.coordinates.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> Iter<'_, 's, 'arena, 'region> {
        Iter::new(&self.coordinates)
    }
}

impl<'a, 's, 'arena, 'region> IntoIterator for &'a Coordinates<'s, 'arena, 'region> {
    type Item = Option<GeoCoord>;
    type IntoIter = Iter<'a, 's, 'arena, 'region>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
