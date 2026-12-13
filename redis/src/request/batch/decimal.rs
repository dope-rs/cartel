use core::{fmt::NumBuffer, mem::MaybeUninit, num::NonZero};

pub trait Decimal: Copy {
    type Buffer;
    fn format(self, slot: &mut MaybeUninit<Self::Buffer>) -> &[u8];
}

impl Decimal for i64 {
    type Buffer = NumBuffer<i64>;

    fn format(self, slot: &mut MaybeUninit<Self::Buffer>) -> &[u8] {
        self.format_into(slot.write(NumBuffer::new())).as_bytes()
    }
}

impl Decimal for u64 {
    type Buffer = NumBuffer<u64>;

    fn format(self, slot: &mut MaybeUninit<Self::Buffer>) -> &[u8] {
        self.format_into(slot.write(NumBuffer::new())).as_bytes()
    }
}

impl Decimal for NonZero<u64> {
    type Buffer = NumBuffer<u64>;

    fn format(self, slot: &mut MaybeUninit<Self::Buffer>) -> &[u8] {
        self.get().format(slot)
    }
}

impl Decimal for f64 {
    type Buffer = ryu::Buffer;

    fn format(self, slot: &mut MaybeUninit<Self::Buffer>) -> &[u8] {
        let digits = if self == 0.0 {
            "0"
        } else if self.is_nan() {
            "nan"
        } else if self.is_infinite() {
            if self > 0.0 { "inf" } else { "-inf" }
        } else {
            slot.write(ryu::Buffer::new()).format_finite(self)
        };
        digits.as_bytes()
    }
}
