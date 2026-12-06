use crate::common::postgres::Notification;
use std::ops::Range;

pub const COMMAND: &str = "SELECT 1";
pub const SEED: [Notification<'_>; 3] = [(23, "é", "🦀"), (37, "", "body"), (41, "", "")];

pub const BATCHES: [(&[Notification<'_>], Range<usize>, u64); 2] = [
    (
        &[
            (51, "", "aa"),
            (52, "", "bb"),
            (53, "", "cc"),
            (54, "", "dd"),
            (55, "", "01234567890"),
        ],
        1..4,
        2,
    ),
    (
        &[(61, "", "aaaa"), (62, "", "bbbbb"), (63, "", "ccccccc")],
        2..3,
        4,
    ),
];
pub const BUDGET: [Notification<'_>; 1] = [(73, "", "0123456789")];
