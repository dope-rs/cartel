use crate::protocol::parser::{
    Tape,
    frame::{Data, Scored, groups::Owner, record::ScoreIter},
};
use o3::buffer::storage;

type Text<'s, 'd> = storage::raw::Pairs<Tape<'s, (Data<'d>, bool, u32)>>;
pub struct Scores<'s, 'a, 'd>(pub(super) Owner<'s, 'a, 'd, Scored, Text<'s, 'd>>);

impl<'s, 'd> Scores<'s, '_, 'd> {
    pub fn len(&self) -> usize {
        self.0.len() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> ScoreIter<'_, 's, 'd> {
        ScoreIter(match &self.0 {
            Owner::Rows(batch, _) => Some(batch.get().iter()),
            Owner::Nil(_) => None,
            Owner::Empty(never) => match *never {},
        })
    }
}

impl<'r, 's, 'd> IntoIterator for &'r Scores<'s, '_, 'd> {
    type Item = (&'r str, f64);
    type IntoIter = ScoreIter<'r, 's, 'd>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
