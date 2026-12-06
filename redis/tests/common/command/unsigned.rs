const SCAN: &[u8] = b"*2\r\n$4\r\nSCAN\r\n$1\r\n0\r\n";
const EVAL: &[u8] = b"*3\r\n$4\r\nEVAL\r\n$1\r\n0\r\n$1\r\n0\r\n";

pub const SCRIPT: [(&[u8], &[u8]); 10] = [
    (SCAN, b"*2\r\n$20\r\n18446744073709551615\r\n*0\r\n"),
    (SCAN, b"*2\r\n$2\r\n-1\r\n*0\r\n"),
    (EVAL, b"$21\r\n+18446744073709551615\r\n"),
    (EVAL, b"+18446744073709551615\r\n"),
    (EVAL, b"$21\r\n18446744073709551616x\r\n"),
    (EVAL, b"$2\r\n-1\r\n"),
    (EVAL, b"$20\r\n-9223372036854775808\r\n"),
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
];
