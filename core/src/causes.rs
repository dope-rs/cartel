const MOST: usize = 64;

/// why statements were refused, each reason kept once for good
pub struct Causes<E: 'static> {
    known: Vec<&'static E>,
    rest: &'static E,
}

impl<E: PartialEq> Causes<E> {
    pub const fn new(rest: &'static E) -> Self {
        Self {
            known: Vec::new(),
            rest,
        }
    }

    pub fn keep(&mut self, cause: E) -> &'static E {
        if let Some(known) = self.known.iter().find(|known| ***known == cause) {
            return known;
        }
        if self.known.len() == MOST {
            return self.rest;
        }
        let cause = Box::leak(Box::new(cause));
        self.known.push(cause);
        cause
    }
}
