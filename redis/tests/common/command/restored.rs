use crate::common::session::{CAPACITIES, held::PING};

const GET_USER: &[u8] = b"*3\r\n$3\r\nACL\r\n$7\r\nGETUSER\r\n$4\r\nuser\r\n";
const SET_NX: &[u8] = b"*4\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\nval\r\n$2\r\nNX\r\n";
const GEO_POS_ONE: &[u8] = b"*3\r\n$6\r\nGEOPOS\r\n$3\r\nmap\r\n$1\r\na\r\n";
const MEMBERS: &[u8] = b"*2\r\n$1\r\na\r\n$1\r\nb\r\n";
const FULL_REPLY: [u8; CAPACITIES.response_bytes] = {
    let mut bytes = [b'x'; CAPACITIES.response_bytes];
    bytes[0] = b'+';
    let end = bytes.len();
    bytes[end - 2] = b'\r';
    bytes[end - 1] = b'\n';
    bytes
};

pub const COORDINATES: (&[u8], &[u8]) = (
    b"*4\r\n$6\r\nGEOPOS\r\n$3\r\nmap\r\n$1\r\na\r\n$1\r\nb\r\n",
    b"*2\r\n*2\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n*-1\r\n",
);
pub const PAGE: (&[u8], &[u8]) = (
    b"*5\r\n$5\r\nZSCAN\r\n$5\r\nboard\r\n$2\r\n17\r\n$5\r\nCOUNT\r\n$3\r\n100\r\n",
    b"*2\r\n$2\r\n23\r\n*4\r\n$1\r\na\r\n$3\r\n2.5\r\n$1\r\nb\r\n$2\r\n-1\r\n",
);

pub const SCRIPT: &[(&[u8], &[u8])] = &[
    (
        b"*5\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\nval\r\n$2\r\nPX\r\n$4\r\n1250\r\n",
        b"+OK\r\n",
    ),
    (SET_NX, b"+OK\r\n"),
    (SET_NX, b"$-1\r\n"),
    (b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$2\r\n60\r\n", b":1\r\n"),
    (
        b"*3\r\n$11\r\nINCRBYFLOAT\r\n$3\r\nkey\r\n$4\r\n1.25\r\n",
        b"$3\r\n2.5\r\n",
    ),
    (
        b"*4\r\n$13\r\nZRANGEBYSCORE\r\n$5\r\nboard\r\n$4\r\n-inf\r\n$3\r\ninf\r\n",
        MEMBERS,
    ),
    (b"*2\r\n$4\r\nRPOP\r\n$4\r\nlist\r\n", b"$-1\r\n"),
    (
        b"*4\r\n$6\r\nLRANGE\r\n$4\r\nlist\r\n$1\r\n0\r\n$2\r\n-1\r\n",
        MEMBERS,
    ),
    (
        b"*5\r\n$6\r\nGEOADD\r\n$3\r\nmap\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n$1\r\na\r\n",
        b":1\r\n",
    ),
    (b"*4\r\n$7\r\nGEODIST\r\n$3\r\nmap\r\n$1\r\na\r\n$1\r\nb\r\n", b"$-1\r\n"),
    (
        b"*5\r\n$7\r\nGEODIST\r\n$3\r\nmap\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nm\r\n",
        b"$4\r\n4.25\r\n",
    ),
    (
        b"*5\r\n$7\r\nGEODIST\r\n$3\r\nmap\r\n$1\r\na\r\n$1\r\nb\r\n$5\r\nyards\r\n",
        b"-ERR unsupported unit\r\n",
    ),
    COORDINATES,
    (PING, &FULL_REPLY),
    (
        b"*8\r\n$9\r\nGEOSEARCH\r\n$3\r\nmap\r\n$10\r\nFROMLONLAT\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n$8\r\nBYRADIUS\r\n$3\r\n3.5\r\n$2\r\nkm\r\n",
        MEMBERS,
    ),
    (GEO_POS_ONE, b"*1\r\n*1\r\n$4\r\n1.25\r\n"),
    (GEO_POS_ONE, b"*1\r\n+bad\r\n"),
    (
        COORDINATES.0,
        b"*2\r\n*2\r\n$4\r\n1.25\r\n$4\r\n-2.5\r\n*2\r\n$3\r\n3.5\r\n$3\r\nx.y\r\n",
    ),
    (b"*2\r\n$6\r\nGEOPOS\r\n$3\r\nmap\r\n", b"*0\r\n"),
    (b"*2\r\n$4\r\nTYPE\r\n$3\r\nkey\r\n", b"+string\r\n"),
    (b"*2\r\n$4\r\nTYPE\r\n$3\r\nkey\r\n", b"+OK\r\n"),
    (b"*3\r\n$5\r\nDEBUG\r\n$6\r\nOBJECT\r\n$3\r\nkey\r\n", b"+OK\r\n"),
    (
        b"*6\r\n$4\r\nSCAN\r\n$2\r\n17\r\n$5\r\nMATCH\r\n$2\r\na*\r\n$5\r\nCOUNT\r\n$3\r\n100\r\n",
        b"*2\r\n$1\r\n0\r\n*0\r\n",
    ),
    PAGE,
    PAGE,
    PAGE,
    (PAGE.0, b"*2\r\n$2\r\n23\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n+OK\r\n"),
    (PING, b"*2\r\n*0\r\n*2\r\n$-1\r\n:7\r\n"),
    (PING, b"*2\r\n*2\r\n:1\r\n-ERR first\r\n-ERR later\r\n"),
    (PING, b"+PONG\r\n"),
    (
        b"*5\r\n$4\r\nXADD\r\n$3\r\nkey\r\n$1\r\n*\r\n$1\r\n\0\r\n$0\r\n\r\n",
        b"$3\r\n1-0\r\n",
    ),
    (
        b"*4\r\n$4\r\nXADD\r\n$3\r\nkey\r\n$1\r\n*\r\n$5\r\nfield\r\n",
        b"-ERR wrong number of arguments for 'xadd' command\r\n",
    ),
    (
        b"*4\r\n$4\r\nXDEL\r\n$3\r\nkey\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n",
        b":2\r\n",
    ),
    (
        b"*5\r\n$4\r\nXACK\r\n$3\r\nkey\r\n$5\r\ngroup\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n",
        b":2\r\n",
    ),
    (
        b"*5\r\n$4\r\nZADD\r\n$5\r\nboard\r\n$2\r\nXX\r\n$1\r\n0\r\n$7\r\nmissing\r\n",
        b":0\r\n",
    ),
    (b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", b"$-1\r\n"),
    (b"*2\r\n$4\r\nDUMP\r\n$3\r\nkey\r\n", b"$2\r\n\0\xff\r\n"),
    (GET_USER, b"-ERR \xff\r\n"),
    (GET_USER, b"$-1\r\n"),
    (
        b"*5\r\n$3\r\nACL\r\n$7\r\nSETUSER\r\n$4\r\nuser\r\n$2\r\non\r\n$3\r\n>s\0\r\n",
        b"-ERR invalid ACL rule\r\n",
    ),
    (b"*1\r\n$4\r\nINFO\r\n", b"$3\r\nall\r\n"),
    (
        b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\n0\r\n",
        b"-ERR syntax error\r\n",
    ),
    (
        b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\nEX\r\n$1\r\n1\r\n",
        b"+OK\r\n",
    ),
    (
        b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\nPX\r\n$20\r\n18446744073709551615\r\n",
        b"-ERR value is not an integer or out of range\r\n",
    ),
    (
        b"*5\r\n$5\r\nBITOP\r\n$3\r\nXOR\r\n$1\r\nd\r\n$1\r\na\r\n$1\r\nb\r\n",
        b":8\r\n",
    ),
    (b"*6\r\n$4\r\nHSET\r\n$3\r\nu:1\r\n$4\r\nname\r\n$5\r\nalice\r\n$3\r\nage\r\n$2\r\n30\r\n", b":2\r\n"),
    (b"*4\r\n$7\r\nHINCRBY\r\n$8\r\ncounters\r\n$1\r\na\r\n$2\r\n-5\r\n", b":-5\r\n"),
    (b"*4\r\n$3\r\nDEL\r\n$1\r\na\r\n$2\r\nbb\r\n$3\r\nccc\r\n", b":3\r\n"),
    (b"*4\r\n$4\r\nZADD\r\n$2\r\nlb\r\n$3\r\n3.5\r\n$5\r\nalice\r\n", b":1\r\n"),
    (b"*4\r\n$5\r\nLPUSH\r\n$1\r\nq\r\n$1\r\nx\r\n$1\r\ny\r\n", b":2\r\n"),
    (b"*3\r\n$6\r\nRENAME\r\n$1\r\na\r\n$1\r\nb\r\n", b"+OK\r\n"),
    (b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n", b"-ERR This instance has cluster support disabled\r\n"),
];
