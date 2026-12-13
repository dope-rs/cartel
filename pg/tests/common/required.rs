use dope_test::harness::peer;

use crate::common::postgres::{
    Error, Frame,
    startup::{self, IDLE, Stream as _},
};

cartel_pg::pg_database! {
    #[catalog]
    pub struct Database;
    pub enum Item {}

    impl Item {
        #[query(required)]
        pub fn rename(id: i32, name: &str) {
            (
                r#"UPDATE "items" AS q0_0 SET "name" = $2 WHERE q0_0."id" = $1"#,
                (id, name),
            )
        }
    }
}

#[derive(Clone, Copy)]
pub enum Case {
    Prefix(usize),
    Arity(i16),
    Settle,
    BadTag,
    Reject(u8),
}

impl Case {
    pub fn serve(self, socket: &mut &peer::Stream<'_>) -> Result<(), Error> {
        startup::read(socket)?;
        socket.write_all(startup::AUTHENTICATED)?;
        let oids = b"\0\x02\0\0\0\x17\0\0\0\x19";
        let arity = match self {
            Self::Arity(n) => n.to_be_bytes(),
            _ => [0; 2],
        };
        let body: &[u8] = match self {
            Self::Prefix(len) => &oids[..len],
            Self::Arity(_) => &arity,
            _ => oids,
        };
        socket.sync(&Frame::batch([
            Frame::new(b'1', b""),
            Frame::new(b't', body),
            Frame::new(b'n', b""),
            Frame::new(b'Z', b"I"),
        ]))?;
        match self {
            Self::Prefix(_) | Self::Arity(_) => return socket.read_closed(),
            Self::Settle => {
                let empty = Frame::new(b'C', b"UPDATE 0\0").encode();
                let pending = Frame::new(b'A', b"\0\0\0\x01required\0pending\0").encode();
                let one = Frame::new(b'C', b"UPDATE 1\0").encode();
                let max = Frame::new(b'C', b"UPDATE 18446744073709551615\0").encode();
                let late = Frame::batch([
                    Frame::new(b'E', b"SERROR\0C23505\0Mlate sync\0\0"),
                    Frame::new(b'Z', b"I"),
                ]);
                for (end, update) in [(IDLE, &one), (late.as_slice(), &max), (IDLE, &one)] {
                    socket.sync(&empty)?;
                    socket.write_all(&pending)?;
                    socket.sync(end)?;
                    socket.write_all(update)?;
                    socket.write_all(IDLE)?;
                }
                socket.sync(&empty)?;
                socket.write_all(IDLE)?;
            }
            Self::BadTag => socket.sync(&Frame::new(b'C', b"UPDATE 0x\0").encode())?,
            Self::Reject(b'G') => socket.sync(&Frame::new(b'G', b"\0\0\0").encode())?,
            Self::Reject(tag) => socket.sync(&Frame::header(tag, 0))?,
        }
        socket.read_closed()
    }
}
