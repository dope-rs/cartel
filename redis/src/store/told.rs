use crate::store::mark;
use dope_fiber::resource::store;
use o3::data::bytes;
use std::{cell, collections, rc};

/// words that a cache may leave unheard before all that it holds goes
const MOST: usize = 4 << 10;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum State {
    /// nobody has asked yet
    #[default]
    New,
    Stands,
    Away,
}

/// one cache of the worker: what it has not heard yet, and the keys that it looks for
struct Room {
    name: Box<str>,
    is_lost: bool,
    /// the keys that have changed, one behind the other, and how long each of them is
    gone: bytes::Rest<Vec<u8>>,
    sizes: collections::VecDeque<usize>,
    looks: collections::VecDeque<(u32, rc::Rc<[u8]>)>,
}

impl Room {
    fn lose(&mut self) {
        self.is_lost = true;
        self.gone = bytes::Rest::default();
        self.sizes.clear();
    }

    /// what Redis says of a key before it answers him who looks for it is past
    fn change(&mut self, key: &[u8]) {
        let own = key.strip_prefix(self.name.as_bytes());
        let Some(own) = own.and_then(|rest| rest.strip_prefix(b":")) else {
            return;
        };
        if self.looks.iter().any(|(_number, look)| **look == *key) {
            return;
        }
        if self.sizes.len() == MOST {
            self.lose();
        }
        self.gone.put(own);
        self.sizes.push_back(own.len());
    }
}

#[derive(Default)]
struct Inner {
    state: State,
    count: u32,
    rooms: Vec<Option<Room>>,
    trouble: Option<crate::Error>,
}

/// what Redis tells the caches of one worker
#[derive(Clone, Default)]
pub(crate) struct Told(rc::Rc<cell::RefCell<Inner>>);

impl Told {
    pub(super) fn side(&self, name: &str) -> Option<Side> {
        let signs = mark::Signs::open()?;
        let rooms = &mut self.0.borrow_mut().rooms;
        let at = rooms
            .iter()
            .position(Option::is_none)
            .unwrap_or(rooms.len());
        if at == rooms.len() {
            rooms.push(None);
        }
        rooms[at] = Some(Room {
            name: name.into(),
            is_lost: false,
            gone: bytes::Rest::default(),
            sizes: collections::VecDeque::new(),
            looks: collections::VecDeque::new(),
        });
        Some(Side {
            told: self.clone(),
            at,
            signs,
        })
    }

    /// the connection stands, and Redis tells on it
    pub(crate) fn stands(&self) {
        self.0.borrow_mut().state = State::Stands;
    }

    /// a key that was read here has changed, or all of them
    pub(crate) fn change(&self, key: Option<&[u8]>) {
        for room in self.0.borrow_mut().rooms.iter_mut().flatten() {
            match key {
                Some(key) => room.change(key),
                None => room.lose(),
            }
        }
    }

    /// from here on it is news for him who looked under this number
    pub(crate) fn answered(&self, number: u32) {
        for room in self.0.borrow_mut().rooms.iter_mut().flatten() {
            if let Some(at) = room.looks.iter().position(|(look, _key)| *look == number) {
                room.looks.remove(at);
                return;
            }
        }
    }

    /// the connection broke: what was read over it is forgotten
    pub(crate) fn lost(&self) {
        use std::mem::replace;
        let was = replace(&mut self.0.borrow_mut().state, State::Away);
        if was == State::Stands {
            self.change(None);
        }
    }

    pub(crate) fn trouble(&self) -> Option<crate::Error> {
        self.0.borrow_mut().trouble.take()
    }
}

/// the side of one cache
pub(super) struct Side {
    told: Told,
    at: usize,
    pub(super) signs: mark::Signs,
}

impl Drop for Side {
    fn drop(&mut self) {
        self.told.0.borrow_mut().rooms[self.at] = None;
    }
}

impl Side {
    fn state(&self) -> State {
        self.told.0.borrow().state
    }

    pub(super) fn is_on(&self) -> bool {
        self.state() == State::Stands
    }

    /// nobody waits for a Redis that is away, it is dialled again beside
    pub(super) fn is_away(&self) -> bool {
        self.state() == State::Away
    }

    pub(super) fn fail(&self, error: crate::Error) {
        let inner = &mut *self.told.0.borrow_mut();
        inner.trouble = Some(error);
        if inner.state == State::New {
            inner.state = State::Away;
        }
    }

    /// Redis said something that cannot be: nothing of it holds
    pub(super) fn doubt(&self) {
        self.told.change(None);
    }

    pub(super) fn news<K: std::str::FromStr>(&self) -> Option<store::News<K>> {
        use std::{mem::take, str::from_utf8};
        let mut inner = self.told.0.borrow_mut();
        let room = inner.rooms[self.at].as_mut()?;
        if take(&mut room.is_lost) {
            return Some(store::News::Lost);
        }
        let size = room.sizes.pop_front()?;
        let key = from_utf8(&room.gone.as_ref()[..size]).ok();
        let key = key.and_then(|key| key.parse().ok());
        room.gone.take(size);
        Some(key.map_or(store::News::Lost, store::News::Gone))
    }

    pub(super) fn look(&self, key: rc::Rc<[u8]>) -> Look<'_> {
        use crate::lane::Kind;
        let inner = &mut *self.told.0.borrow_mut();
        let number = inner.count;
        inner.count = (number + 1) % Kind::LOOKS;
        if let Some(room) = &mut inner.rooms[self.at] {
            room.looks.push_back((number, key));
        }
        Look { side: self, number }
    }
}

/// one cache looks for one key
pub(super) struct Look<'s> {
    side: &'s Side,
    pub(super) number: u32,
}

impl Drop for Look<'_> {
    fn drop(&mut self) {
        self.side.told.answered(self.number);
    }
}
