use o3::{data::line, proof::outcome};

pub(crate) struct Stock<T, const K: usize> {
    pub(super) rows: line::Rows<T, K>,
    free: line::Stack<T, 0>,
}

impl<T, const K: usize> Stock<T, K> {
    pub(super) const BLANK: Self = Self {
        rows: line::Rows::BLANK,
        free: line::Stack::BLANK,
    };

    pub(super) fn put(&mut self, item: T) -> Result<line::Key<T>, outcome::Depleted> {
        Ok(self.free.room(&mut self.rows)?.push(item))
    }

    pub(super) fn spare(&mut self, at: line::Key<T>) {
        self.free.push(&mut self.rows, at);
    }

    pub(super) fn retire(
        &mut self,
        line: &mut line::Line<T, 0>,
        at: line::Key<T>,
    ) -> Option<&mut T> {
        self.free.take(line, &mut self.rows, at)
    }
}
