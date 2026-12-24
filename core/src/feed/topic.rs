use crate::feed::{self, mail};
use o3::{data::line, proof::outcome};
use std::{collections, rc};

pub(super) struct Seat<P: feed::Post> {
    pub(super) topic: line::Key<Topic<P>>,
    pub(super) at: line::Key<mail::Mail<P>>,
    pub(super) fresh: Option<Box<mail::Kept<P>>>,
}

pub(super) struct Seats<P: feed::Post> {
    pub(super) stock: feed::Stock<Seat<P>, 2>,
    pub(super) used: usize,
}

impl<P: feed::Post> Seats<P> {
    pub(super) fn put(&mut self, seat: Seat<P>) -> Result<line::Key<Seat<P>>, outcome::Depleted> {
        let at = self.stock.put(seat)?;
        self.used += 1;
        Ok(at)
    }

    pub(super) fn retire(
        &mut self,
        line: &mut line::Line<Seat<P>, 0>,
        at: line::Key<Seat<P>>,
    ) -> Option<&mut Seat<P>> {
        let seat = self.stock.retire(line, at)?;
        self.used -= 1;
        Some(seat)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum State {
    Off,
    Asked,
    On,
    Quit,
}

pub(super) struct Topic<P: feed::Post> {
    pub(super) name: feed::Name<P::Text>,
    pub(super) seats: line::Line<Seat<P>, 0>,
    pub(super) fresh: line::Line<Seat<P>, 0>,
    pub(super) state: State,
    pub(super) is_due: bool,
    pub(super) refused: Option<P::Report>,
}

impl<P: feed::Post> Topic<P> {
    pub(super) fn is_used(&self) -> bool {
        !self.seats.is_empty() || !self.fresh.is_empty()
    }

    pub(super) fn end(&self) -> Option<Result<(), P::Report>> {
        if let Some(report) = &self.refused {
            return Some(Err(report.clone()));
        }
        match (self.state, self.is_used()) {
            (State::On, true) | (State::Off, false) => Some(Ok(())),
            _ => None,
        }
    }

    pub(super) fn needs(&self) -> Option<bool> {
        match (self.state, self.is_used()) {
            _ if self.refused.is_some() => None,
            (State::Off, true) => Some(true),
            (State::On, false) => Some(false),
            _ => None,
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.state == State::Off && !self.is_used() && !self.is_due
    }
}

type Names<P> = collections::BTreeMap<rc::Rc<<P as feed::Post>::Text>, line::Key<Topic<P>>>;

pub(super) struct Topics<P: feed::Post> {
    pub(super) names: [Names<P>; 2],
    pub(super) stock: feed::Stock<Topic<P>, 1>,
}

impl<P: feed::Post> Topics<P> {
    pub(super) fn find(&self, is_glob: bool, text: &P::Text) -> Option<line::Key<Topic<P>>> {
        self.names[usize::from(is_glob)].get(text).copied()
    }

    pub(super) fn make(
        &mut self,
        name: &feed::Name<P::Text>,
    ) -> Result<line::Key<Topic<P>>, outcome::Depleted> {
        use std::collections::btree_map::Entry;
        let names = &mut self.names[usize::from(name.is_glob)];
        match names.entry(name.text.clone()) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) => Ok(*entry.insert(self.stock.put(Topic {
                name: name.clone(),
                seats: line::Line::BLANK,
                fresh: line::Line::BLANK,
                state: State::Off,
                is_due: false,
                refused: None,
            })?)),
        }
    }

    pub(super) fn spare(&mut self, at: line::Key<Topic<P>>) {
        let name = &self.stock.rows[at].name;
        self.names[usize::from(name.is_glob)].remove(&name.text);
        self.stock.spare(at);
    }
}
