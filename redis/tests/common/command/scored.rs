pub const REQUEST: &[u8] =
    b"*5\r\n$9\r\nZREVRANGE\r\n$5\r\nboard\r\n$1\r\n0\r\n$2\r\n-1\r\n$10\r\nWITHSCORES\r\n";

pub enum Scored<'a> {
    Valid,
    Short,
    Odd,
    Member,
    Parse(&'a str, usize, Option<u8>),
    Encoding,
    Text,
}

pub const VALID: &[u8] = b"*4\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$3\r\nbob\r\n$2\r\n-7\r\n";
pub const CASES: [(&[u8], Scored<'_>); 10] = [
    (VALID, Scored::Valid),
    (
        b"*2\r\n*2\r\n$5\r\nalice\r\n,42.5\r\n*2\r\n$3\r\nbob\r\n,-7\r\n",
        Scored::Valid,
    ),
    (b"*1\r\n*1\r\n$5\r\nalice\r\n", Scored::Short),
    (
        b"*3\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$3\r\nbob\r\n",
        Scored::Odd,
    ),
    (b"*2\r\n+alice\r\n$4\r\n42.5\r\n", Scored::Member),
    (
        b"*2\r\n$5\r\nalice\r\n$3\r\nx.y\r\n",
        Scored::Parse("x.y", 0, Some(b'x')),
    ),
    (
        b"*2\r\n$5\r\nalice\r\n$5\r\n-iNfi\r\n",
        Scored::Parse("-iNfi", 5, None),
    ),
    (
        b"*2\r\n$5\r\nalice\r\n$5\r\n+NaN!\r\n",
        Scored::Parse("+NaN!", 4, Some(b'!')),
    ),
    (b"*2\r\n$5\r\nalice\r\n$2\r\n+\xff\r\n", Scored::Encoding),
    (
        b"*4\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$1\r\n\xff\r\n$2\r\n-7\r\n",
        Scored::Text,
    ),
];
