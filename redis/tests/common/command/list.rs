pub const MEMBERS: &[u8] = b"*2\r\n$8\r\nSMEMBERS\r\n$3\r\nset\r\n";
pub const ENTRIES: &[u8] = b"*2\r\n$7\r\nHGETALL\r\n$4\r\nhash\r\n";
pub const ARRAY: &[u8] = b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n";

pub const REPLIES: [&[u8]; 2] = [
    b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n",
    b"*4\r\n$1\r\nx\r\n$1\r\n3\r\n$1\r\ny\r\n$1\r\n4\r\n",
];
