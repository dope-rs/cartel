use crate::{defaults, lane};
use dope_manifold::desk;
use o3::proof::width;
use std::num;

pub struct Redis;

impl Redis {
    pub(crate) const GROUPS: num::NonZeroU32 = <num::NonZeroU32 as width::Given<2>>::GIVEN;
    /// the group of the one connection on which the caches of a worker ask and are told
    pub(crate) const TOLD: usize = 1;
}

#[derive(Clone, Copy)]
pub struct Ask {
    pub(crate) kind: Packed,
    pub(crate) most: u32,
}

impl Ask {
    pub(crate) const fn new(kind: Kind, most: u32) -> Self {
        let kind = Packed::new(kind);
        Self { kind, most }
    }

    pub const fn keep(most: u32) -> Self {
        Self::new(Kind::Keep, most)
    }

    pub const fn batch(count: u32, most: u32) -> Self {
        Self::new(Kind::Batch(count), most)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    One,
    Keep,
    Change,
    Watch,
    Script,
    End,
    /// a cache fills a key: behind the answer its own write comes back
    Fill,
    /// a cache looks for a key, under this number
    Look(u32),
    Batch(u32),
}

impl Kind {
    /// how many looks have numbers of their own
    pub(crate) const LOOKS: u32 = 1 << 28;

    pub(crate) const fn skim(self) -> lane::Skim {
        use crate::lane::End;
        match self {
            Self::Batch(count) => lane::Skim::batch(count as usize),
            Self::Look(_) => lane::Skim::many(3, End::Plain),
            Self::Fill => lane::Skim::one(End::Fill),
            Self::End => lane::Skim::one(End::Status),
            Self::Script => lane::Skim::one(End::Script),
            Self::One | Self::Keep | Self::Change | Self::Watch => lane::Skim::NEW,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Packed(u32);

const _: () = assert!(
    defaults::COMMAND <= 1 << 29,
    "the count of a batch has 29 bits"
);

impl Packed {
    pub(crate) const fn new(kind: Kind) -> Self {
        Self(match kind {
            Kind::One => 0,
            Kind::Keep => 1,
            Kind::Change => 2,
            Kind::Watch => 3,
            Kind::Script => 4,
            Kind::End => 5,
            Kind::Fill => 6,
            Kind::Look(number) => (1 + number % Kind::LOOKS) << 3 | 6,
            Kind::Batch(count) => count << 3 | 7,
        })
    }

    pub(crate) const fn kind(self) -> Kind {
        match self.0 & 7 {
            0 => Kind::One,
            1 => Kind::Keep,
            2 => Kind::Change,
            3 => Kind::Watch,
            4 => Kind::Script,
            5 => Kind::End,
            6 => match self.0 >> 3 {
                0 => Kind::Fill,
                number => Kind::Look(number - 1),
            },
            _ => Kind::Batch(self.0 >> 3),
        }
    }
}

impl desk::Pool for Redis {
    type Query = Ask;
    type Reply = lane::First;
    type Fault = crate::Fault;
    type Pin = ();
    type Own = lane::Own;
    const DEPTH: usize = defaults::FLIGHT;
    const ENDLESS: bool = false;
    const MOST: u32 = defaults::ANSWER;
    const UP: usize = defaults::QUESTION;
    const RETRY: desk::Retry = defaults::RETRY;
    const WARM: bool = false;
    const LEAN: bool = true;

    fn most(query: &Ask) -> u32 {
        query.most
    }

    fn again(query: &mut Ask) {
        if let Kind::Script = query.kind.kind() {
            query.kind = Packed::new(Kind::One);
        }
    }
}
