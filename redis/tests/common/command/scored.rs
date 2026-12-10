pub const REQUEST: &[u8] =
    b"*5\r\n$9\r\nZREVRANGE\r\n$5\r\nboard\r\n$1\r\n0\r\n$2\r\n-1\r\n$10\r\nWITHSCORES\r\n";

#[derive(Clone, Copy)]
pub enum Scored {
    Valid,
    Nested,
    Short,
    Odd,
    Member,
    Score,
    Prefix,
    Suffix,
    Encoding,
    Text,
}

impl Scored {
    pub const fn reply<'a>(self) -> &'a [u8] {
        match self {
            Self::Valid => b"*4\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$3\r\nbob\r\n$2\r\n-7\r\n",
            Self::Nested => b"*2\r\n*2\r\n$5\r\nalice\r\n,42.5\r\n*2\r\n$3\r\nbob\r\n,-7\r\n",
            Self::Short => b"*1\r\n*1\r\n$5\r\nalice\r\n",
            Self::Odd => b"*3\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$3\r\nbob\r\n",
            Self::Member => b"*2\r\n+alice\r\n$4\r\n42.5\r\n",
            Self::Score => b"*2\r\n$5\r\nalice\r\n$3\r\nx.y\r\n",
            Self::Prefix => b"*2\r\n$5\r\nalice\r\n$5\r\n-iNfi\r\n",
            Self::Suffix => b"*2\r\n$5\r\nalice\r\n$5\r\n+NaN!\r\n",
            Self::Encoding => b"*2\r\n$5\r\nalice\r\n$2\r\n+\xff\r\n",
            Self::Text => b"*4\r\n$5\r\nalice\r\n$4\r\n42.5\r\n$1\r\n\xff\r\n$2\r\n-7\r\n",
        }
    }
}
