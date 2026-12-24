/// a statement and its number in the catalog
pub struct Place<'a, T> {
    pub at: u16,
    pub item: &'a T,
}

impl<'a, T> Place<'a, T> {
    pub const fn count(lists: &[&[T]]) -> usize {
        let mut count = 0;
        let mut lists = lists;
        while let [list, rest @ ..] = lists {
            count += list.len();
            lists = rest;
        }
        assert!(
            count < u16::MAX as usize,
            "a catalog holds at most 65534 statements"
        );
        count
    }

    pub const fn of<S: crate::Holds<Q::Model>, Q: crate::Query>(lists: &'a [&'a [T]]) -> Self {
        let at = S::FIRST + Q::INDEX;
        assert!(
            at < Self::count(lists),
            "the catalog does not hold this statement in the place that it names"
        );
        let (mut list, mut left) = (0, at);
        while left >= lists[list].len() {
            left -= lists[list].len();
            list += 1;
        }
        Self {
            at: at as u16,
            item: &lists[list][left],
        }
    }
}
