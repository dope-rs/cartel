pub mod deadline;
pub mod dsl;
pub mod frame;
pub mod memory;
pub mod queue;
pub mod sql;

pub use dope_fiber::reply;

pub mod raw {
    /// Writes unsigned decimal digits and borrows the initialized suffix.
    #[inline]
    pub fn write_digits(buffer: &mut [u8; 20], mut value: u64) -> &[u8] {
        // SAFETY: u64 has at most 20 decimal digits; zero writes one digit.
        let end = unsafe { buffer.as_mut_ptr().add(20) };
        let mut start = end;
        loop {
            // SAFETY: division by ten ends before advancing past the array.
            start = unsafe { start.sub(1) };
            unsafe { start.write(b'0' + (value % 10) as u8) };
            value /= 10;
            if value == 0 {
                break;
            }
        }
        // SAFETY: both pointers are in this array and every suffix byte was written.
        unsafe { std::slice::from_raw_parts(start, end.offset_from(start) as usize) }
    }
}
