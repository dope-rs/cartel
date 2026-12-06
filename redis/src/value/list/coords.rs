use crate::{client::GeoCoord, protocol::parser::storage};
use cartel_core::reply::retain;

/// Optional coordinates retaining a validated parser tape and its value credits.
pub struct Coordinates<'s, 'arena, 'region> {
    pub(crate) coordinates: storage::Region<'s, storage::Coordinate>,
    pub(crate) _values: Option<retain::Values<'arena, 'region>>,
}

impl<'s> Coordinates<'s, '_, '_> {
    pub fn len(&self) -> usize {
        self.coordinates.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> storage::Iter<'_, 's> {
        storage::Iter::new(&self.coordinates)
    }
}

impl<'a, 's> IntoIterator for &'a Coordinates<'s, '_, '_> {
    type Item = Option<GeoCoord>;
    type IntoIter = storage::Iter<'a, 's>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
