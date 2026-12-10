use dope_test::harness::peer;

use crate::common::postgres::{
    Error, Frame, read_empty,
    startup::{self, Stream as _},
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
    Settle,
    Malformed,
    Empty,
    Copy,
}

impl Case {
    pub fn serve(self, socket: &mut &peer::Stream<'_>) -> Result<(), Error> {
        startup::read(socket)?;
        socket.write_all(startup::AUTHENTICATED)?;
        read_empty(socket, b'S')?;
        socket.write_all(&Frame::batch([
            Frame::new(b'1', b""),
            Frame::new(b't', b"\0\x02\0\0\0\x17\0\0\0\x19"),
            Frame::new(b'n', b""),
            Frame::new(b'Z', b"I"),
        ]))?;

        read_empty(socket, b'S')?;
        match self {
            Self::Settle => {
                let empty = Frame::new(b'C', b"UPDATE 0\0").encode();
                let pending = Frame::new(b'A', b"\0\0\0\x01required\0pending\0").encode();
                for (late, count) in [
                    (false, b"1".as_slice()),
                    (true, b"18446744073709551615"),
                    (false, b"1"),
                ] {
                    socket.write_all(&empty)?;
                    socket.write_all(&pending)?;
                    read_empty(socket, b'S')?;
                    if late {
                        socket.write_all(
                            &Frame::new(b'E', b"SERROR\0C23505\0Mlate sync\0\0").encode(),
                        )?;
                    }
                    socket.write_all(startup::IDLE)?;
                    socket.write_all(
                        &Frame::new(b'C', &[b"UPDATE ", count, b"\0"].concat()).encode(),
                    )?;
                    socket.write_all(startup::IDLE)?;
                    read_empty(socket, b'S')?;
                }
                socket.write_all(&empty)?;
                socket.write_all(startup::IDLE)?;
            }
            Self::Malformed => socket.write_all(&Frame::new(b'C', b"UPDATE 0x\0").encode())?,
            Self::Empty => socket.write_all(&Frame::header(b'I', 0))?,
            Self::Copy => socket.write_all(&Frame::new(b'G', b"\0\0\0").encode())?,
        }
        socket.read_closed()
    }
}
