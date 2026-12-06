#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Memory {
    pub sqlite_bytes: usize,
    pub results: Results,
    pub statement_bytes: usize,
    pub cache: Cache,
    pub lookaside: Lookaside,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Results {
    pub rows: usize,
    pub bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Cache {
    pub main_bytes: usize,
    pub temporary_bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Lookaside {
    slot_bytes: u16,
    slots: u16,
}

impl Lookaside {
    pub const DISABLED: Self = Self {
        slot_bytes: 0,
        slots: 0,
    };

    pub const fn try_new(bytes: u16, slots: u16) -> Option<Self> {
        if bytes as usize <= size_of::<usize>()
            || !bytes.is_multiple_of(8)
            || slots == 0
            || bytes as u32 * slots as u32 > 0x7fff0000
        {
            return None;
        }
        Some(Self {
            slot_bytes: bytes,
            slots,
        })
    }

    pub const fn slot_bytes(self) -> usize {
        self.slot_bytes as usize
    }

    pub const fn slots(self) -> usize {
        self.slots as usize
    }

    pub const fn bytes(self) -> usize {
        const { assert!(usize::BITS >= 2 * u16::BITS) };
        self.slot_bytes() * self.slots()
    }

    pub(crate) const fn sqlite_parts(self) -> (i32, i32) {
        (self.slot_bytes as i32, self.slots as i32)
    }
}
