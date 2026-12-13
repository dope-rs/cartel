use crate::common::{connect::PASSWORD, session::held::PING};
use cartel_redis::client::ops::scripts::{Initial, Prepared};
use cartel_redis::protocol::parser::frame::{self, Plan, Step};
use o3::{base::Either, buffer::storage::AllocError};

const AUTH: &[u8] = b"*3\r\n$4\r\nAUTH\r\n$5\r\nalice\r\n$9\r\nswordfish\r\n";
pub const AUTH3: &[u8] =
    b"*5\r\n$5\r\nHELLO\r\n$1\r\n3\r\n$4\r\nAUTH\r\n$5\r\nalice\r\n$9\r\nswordfish\r\n";

pub const SELECT: &[u8] = b"*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n";

const SETNAME: &[u8] = b"*3\r\n$6\r\nCLIENT\r\n$7\r\nSETNAME\r\n$6\r\nworker\r\n";

const EVAL: &[u8] = b"*4\r\n$4\r\nEVAL\r\n$8\r\nreturn 0\r\n$1\r\n0\r\n$5\r\nscope\r\n";

pub struct Verify<'a>(pub &'a [&'a [u8]]);

impl<'a> Verify<'a> {
    pub fn try_plan(
        self,
    ) -> Result<Plan<impl Initial + Unpin + 'a, 0, 1>, Either<frame::Error, AllocError>> {
        Ok(Plan::new()
            .user("alice", "swordfish")?
            .select(3)
            .name("worker")
            .map_err(Either::Right)?
            .eval(Prepared::try_new(b"return 0", &[] as &[&[u8]], self.0)))
    }
}

pub const REJECTED: &[u8] = b"-ERR rejected handshake stage\r\n";
pub const DENIED: &[u8] = b"-ERR invalid credentials\r\n";

pub const REQUESTS: &[(Step, &[u8], &[u8])] = &[
    (Step::Authenticate, AUTH, b"+OK\r\n"),
    (Step::Select, SELECT, b"+OK\r\n"),
    (Step::SetClientName, SETNAME, b"+OK\r\n"),
    (Step::Eval, EVAL, b":0\r\n"),
];

const INFO: &[u8] = b"*4\r\n$5\r\nproto\r\n:2\r\n$7\r\nmodules\r\n*0\r\n";
pub const INFO3: &[u8] = b"%2\r\n$7\r\nmodules\r\n*0\r\n$5\r\nproto\r\n:3\r\n";
pub const SESSIONS: &[&[(&[u8], &[u8])]] = &[
    &[
        (b"*1\r\n$5\r\nHELLO\r\n", INFO),
        (b"*2\r\n$5\r\nHELLO\r\n$1\r\n2\r\n", INFO),
        (
            b"*2\r\n$5\r\nHELLO\r\n$1\r\n9\r\n",
            b"-NOPROTO unsupported protocol version\r\n",
        ),
        (AUTH, DENIED),
        (
            b"*2\r\n$6\r\nSELECT\r\n$2\r\n-1\r\n",
            b"-ERR DB index is out of range\r\n",
        ),
        (PING, b"+PONG\r\n"),
        (SELECT, b"+OK\r\n"),
        (SETNAME, b"+OK\r\n"),
        (PASSWORD, b"+OK\r\n"),
        super::TRANSACTION[4],
        super::TRANSACTION[5],
    ],
    &[(SELECT, b"+OK\r\n"), (AUTH, DENIED)],
    &[(b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n", INFO3)],
    &[
        (b"*2\r\n$6\r\ncLiEnT\r\n$2\r\niD\r\n", b":71\r\n"),
        (b"*2\r\n$5\r\nwAtCh\r\n$1\r\na\r\n", b"+OK\r\n"),
    ],
    &[(b"*1\r\n$8\r\nEXT.call\r\n", DENIED)],
    &[super::TRANSACTION[0]],
];
