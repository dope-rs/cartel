use crate::{client::GeoCoord, protocol::parser::storage};
use cartel_core::reply::retain;
use o3::depot::queue::pool::fair::credit;

/// Optional coordinates retaining a validated parser tape and its value credits.
pub struct Coordinates<'s, 'arena, 'region> {
    pub(crate) coordinates: storage::Region<'s>,
    pub(crate) _values: Option<credit::DataEdge<'arena, 'region, retain::Wake<'region>, false>>,
}

impl<'s> Coordinates<'s, '_, '_> {
    pub fn len(&self) -> usize {
        self.coordinates.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> storage::Iter<'_, 's> {
        self.coordinates.iter()
    }
}

impl<'a, 's> IntoIterator for &'a Coordinates<'s, '_, '_> {
    type Item = Option<GeoCoord>;
    type IntoIter = storage::Iter<'a, 's>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
