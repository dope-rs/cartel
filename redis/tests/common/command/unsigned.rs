const SCAN: &[u8] = b"*2\r\n$4\r\nSCAN\r\n$1\r\n0\r\n";
const EVAL: &[u8] = b"*3\r\n$4\r\nEVAL\r\n$1\r\n0\r\n$1\r\n0\r\n";

const fn zero_reply(request: &[u8]) -> (&[u8], &[u8]) {
    (request, b"$1\r\n0\r\n")
}

pub const SCRIPT: [(&[u8], &[u8]); 18] = [
    (SCAN, b"*2\r\n$20\r\n18446744073709551615\r\n*0\r\n"),
    (SCAN, b"*2\r\n$2\r\n-1\r\n*0\r\n"),
    (EVAL, b"$21\r\n+18446744073709551615\r\n"),
    (EVAL, b"+18446744073709551615\r\n"),
    (EVAL, b"$21\r\n18446744073709551616x\r\n"),
    (EVAL, b"$2\r\n-1\r\n"),
    (EVAL, b"$20\r\n-9223372036854775808\r\n"),
    (EVAL, b"$-1\r\n"),
    (EVAL, b":-13\r\n"),
    (
        b"*3\r\n$6\r\nINCRBY\r\n$3\r\nkey\r\n$20\r\n-9223372036854775808\r\n",
        b":-9223372036854775808\r\n",
    ),
    (
        b"*3\r\n$6\r\nINCRBY\r\n$3\r\nkey\r\n$19\r\n9223372036854775807\r\n",
        b":+9223372036854775807\r\n",
    ),
    (
        b"*2\r\n$4\r\nSCAN\r\n$20\r\n18446744073709551615\r\n",
        b"*2\r\n$2\r\n-0\r\n*-0\r\n",
    ),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$1\r\n0\r\n"),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$3\r\nnan\r\n"),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$3\r\ninf\r\n"),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$4\r\n-inf\r\n"),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$22\r\n1.7976931348623157e308\r\n"),
    zero_reply(b"*3\r\n$11\r\nINCRBYFLOAT\r\n$1\r\nk\r\n$6\r\n5e-324\r\n"),
];
