use cartel_redis::{
    client::{ops::scripts::Sequence, settings},
    request,
    request::sequence::{Counted, Output},
};
use o3::{base::time::Positive, buffer::segments::Chunks};
use std::cell::Cell;

const EVAL: &[u8] = b"*7\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n2\r\n$8\r\nevent:42\r\n$3\r\n\0\x01\x02\r\n$5\r\nfirst\r\n$6\r\nsecond\r\n";
const NESTED_PAIR: &[u8] = b"*2\r\n$1\r\n1\r\n*3\r\n$-1\r\n$-1\r\n$-1\r\n";
const TREE: &[u8] = b"*4\r\n$2\r\n\0\xff\r\n*3\r\n-ERR \xff\r\n+cached\r\n$-1\r\n:17\r\n*0\r\n";
pub const EVAL_OWNED: &[(&[u8], &[u8])] = &[
    (EVAL, b":17\r\n"),
    (EVAL, b"-ERR retained\r\n"),
    (EVAL, b"*2\r\n$5\r\nfirst\r\n$6\r\nsecond\r\n"),
    (EVAL, b"*2\r\n$4\r\n1.25\r\n:-2\r\n"),
    (EVAL, NESTED_PAIR),
    (EVAL, NESTED_PAIR),
    (EVAL, b"*2\r\n$0\r\n\r\n$1\r\nr\r\n"),
    (EVAL, b"*2\r\n$1\r\nl\r\n$0\r\n\r\n"),
    (EVAL, b"*2\r\n$0\r\n\r\n$0\r\n\r\n"),
    (EVAL, TREE),
    (EVAL, TREE),
    (b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n", b"$3\r\n6.2\r\n"),
];
pub const RECYCLED: &[(&[u8], &[u8])] = {
    const HASH: &[u8] = b"*4\r\n$4\r\nHSET\r\n$3\r\nkey\r\n$5\r\nfield\r\n$5\r\nvalue\r\n";
    const EVAL: &[u8] = b"*4\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n$2\r\nok\r\n";
    &[
        (HASH, b":1\r\n"),
        (HASH, b":0\r\n"),
        (b"*3\r\n$3\r\nDEL\r\n$3\r\none\r\n$3\r\ntwo\r\n", b":2\r\n"),
        (
            b"*4\r\n$4\r\nSADD\r\n$3\r\nset\r\n$3\r\none\r\n$3\r\ntwo\r\n",
            b":2\r\n",
        ),
        (
            b"*5\r\n$4\r\nXACK\r\n$3\r\nkey\r\n$5\r\ngroup\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n",
            b":2\r\n",
        ),
        (EVAL, b"$0\r\n\r\n"),
        (EVAL, b":17\r\n"),
    ]
};

pub struct Segmented<'a, const N: usize> {
    pub(crate) len: usize,
    pub(crate) chunks: [&'a [u8]; N],
}

pub struct Rows<'a, T> {
    pub count: usize,
    pub items: &'a Cell<&'a [T]>,
}

impl<T: request::Bulk> Sequence for Rows<'_, T> {
    fn count(&self) -> usize {
        self.count
    }

    fn write<const KEYS: bool, O: Output>(
        &self,
        out: O,
        declared: usize,
    ) -> Result<O, request::Error> {
        let mut out = out;
        for item in Counted::new(declared, self.items.get().iter()) {
            out.bulk::<KEYS>(item?)?;
        }
        Ok(out)
    }
}

impl<const N: usize> request::Bulk for Segmented<'_, N> {
    fn len(&self) -> usize {
        self.len
    }

    fn chunks(&self) -> Chunks<'_, impl Iterator<Item = &[u8]>> {
        Chunks::Many(self.chunks.iter().copied())
    }
}

pub const RETURN_17: &[u8] = b"return 17";
pub const BULK_EVAL_PREFIX: &[u8] = b"*4\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n0\r\n$";
pub const NO_KEYS: &[&[u8]] = &[];
pub const SPLIT: [Segmented<'_, 4>; 1] = [Segmented {
    len: 12,
    chunks: [b"first", b"", b"\0", b"second"],
}];

pub const KEY_COUNTS: [(usize, &[u8]); 3] = [
    (0, b"*4\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n0\r\n"),
    (9, b"*13\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$1\r\n9\r\n"),
    (10, b"*14\r\n$4\r\nEVAL\r\n$9\r\nreturn 17\r\n$2\r\n10\r\n"),
];
pub const KEY_BULK: &[u8] = b"$1\r\nk\r\n";
pub const SPLIT_BULK: &[u8] = b"$12\r\nfirst\0second\r\n";
pub const ARG_LENGTHS: [usize; 5] = [0, 9, 10, 99, 100];

const MAX_LENGTH: usize = i64::MAX as usize;
pub const PREFIX_ERRORS: [(usize, usize, request::Error); 3] = [
    (
        usize::MAX,
        1,
        request::Error::Add {
            left: usize::MAX,
            right: 1,
        },
    ),
    (
        usize::MAX,
        0,
        request::Error::Add {
            left: 3,
            right: usize::MAX,
        },
    ),
    (
        MAX_LENGTH,
        0,
        request::Error::Length {
            actual: MAX_LENGTH + 3,
            maximum: MAX_LENGTH,
        },
    ),
];
pub const KEY_LENGTH_ERRORS: [(usize, &[usize], request::Error); 4] = [
    (
        1,
        &[],
        request::Error::Items {
            declared: 1,
            actual: 0,
        },
    ),
    (
        0,
        &[usize::MAX],
        request::Error::Items {
            declared: 0,
            actual: 1,
        },
    ),
    (
        2,
        &[usize::MAX],
        request::Error::Length {
            actual: usize::MAX,
            maximum: MAX_LENGTH,
        },
    ),
    (
        2,
        &[MAX_LENGTH, MAX_LENGTH],
        request::Error::Add {
            left: MAX_LENGTH + 75,
            right: MAX_LENGTH,
        },
    ),
];

pub const LIMITS: settings::Capacities = settings::Capacities {
    connections: 1,
    admission_waiters: 1,
    inflight: 1,
    request_frame_bytes: 512,
    response_bytes: 64,
    response_values: 1,
    response_frame_bytes: 64,
    response_frame_values: 1,
};
const LARGE: settings::Capacities = settings::Capacities {
    request_frame_bytes: 256 * 1024,
    ..LIMITS
};
pub const SINGLE: settings::Builder =
    settings::Builder::new(LIMITS).window(Positive::from_secs::<5>());
pub const BULK: settings::Builder =
    settings::Builder::new(LARGE).window(Positive::from_secs::<1>());
pub const RETAINED: settings::Builder = settings::Builder::new(settings::Capacities {
    admission_waiters: 2,
    inflight: 3,
    response_values: 3,
    response_frame_bytes: 48,
    ..LIMITS
})
.window(Positive::from_secs::<5>());
