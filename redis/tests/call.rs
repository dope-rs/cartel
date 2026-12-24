use o3::data::bytes::write;
use redis::{command, words};

fn exact<W: words::Sequence, R: redis::Shape, const N: usize>(
    call: impl Into<command::Held<W, R>>,
    expected: &[u8; N],
) -> Result<(), redis::Error> {
    let mut bytes = [0; N];
    let mut out = write::Window::new(&mut bytes);
    call.into().write(&mut out)?;
    assert_eq!(out.spare(), 0);
    assert_eq!(&bytes, expected);
    Ok(())
}

#[test]
fn simple() -> Result<(), redis::Error> {
    use redis::command::{auth, get, ping, zrangebyscore};
    exact(ping(), b"*1\r\n$4\r\nPING\r\n")?;
    exact(
        get::<String>((b"user:", b"1")),
        b"*2\r\n$3\r\nGET\r\n$6\r\nuser:1\r\n",
    )?;
    exact(
        auth(Some(b"me"), "pw"),
        b"*3\r\n$4\r\nAUTH\r\n$2\r\nme\r\n$2\r\npw\r\n",
    )?;
    exact(
        zrangebyscore::<Vec<String>>("z", 1.25, f64::INFINITY),
        b"*4\r\n$13\r\nZRANGEBYSCORE\r\n$1\r\nz\r\n$4\r\n1.25\r\n$3\r\ninf\r\n",
    )?;
    exact(
        redis::Command::raw::<()>("RAW", ["a", "b"]),
        b"*3\r\n$3\r\nRAW\r\n$1\r\na\r\n$1\r\nb\r\n",
    )
}

#[test]
fn options() -> Result<(), redis::Error> {
    use redis::command::{bitcount, geodist, scan};
    exact(
        scan::<Vec<String>>(0, None, None),
        b"*2\r\n$4\r\nSCAN\r\n$1\r\n0\r\n",
    )?;
    exact(
        scan::<Vec<String>>(2, Some(b"k*"), Some(9)),
        b"*6\r\n$4\r\nSCAN\r\n$1\r\n2\r\n$5\r\nMATCH\r\n$2\r\nk*\r\n$5\r\nCOUNT\r\n$1\r\n9\r\n",
    )?;
    exact(
        bitcount("k", Some((1, -1))),
        b"*4\r\n$8\r\nBITCOUNT\r\n$1\r\nk\r\n$1\r\n1\r\n$2\r\n-1\r\n",
    )?;
    exact(
        geodist("k", "a", "b", None),
        b"*4\r\n$7\r\nGEODIST\r\n$1\r\nk\r\n$1\r\na\r\n$1\r\nb\r\n",
    )
}

#[test]
fn slices() -> Result<(), redis::Error> {
    use redis::command::{mget, mset};
    exact(
        mget::<[String; 2]>(&[b"a", b"b"]),
        b"*3\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n",
    )?;
    exact(
        mset(&[(b"a", b"1"), (b"b", b"2")]),
        b"*5\r\n$4\r\nMSET\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n",
    )
}

#[test]
fn ttl() -> Result<(), redis::Error> {
    use redis::command::{pexpire, set_px};
    use std::time::Duration;
    let ttl = Duration::from_millis(1500);
    let set = b"*5\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\nPX\r\n$4\r\n1500\r\n";
    let renew = b"*3\r\n$7\r\nPEXPIRE\r\n$1\r\nk\r\n$4\r\n1500\r\n";
    exact(set_px("k", "v", ttl), set)?;
    exact(pexpire("k", ttl), renew)
}

struct Lies(usize);

impl words::Sequence for Lies {
    fn len(&self) -> usize {
        self.0
    }

    fn write(&self, words: &mut words::Words<'_, '_>) -> Result<(), redis::Error> {
        words.push(&b"k")?;
        words.push(&-1)
    }
}

const GO: redis::Script = redis::Script::new("go");

#[test]
fn lies() -> Result<(), redis::Error> {
    use redis::words::One;
    exact(
        command::eval::<i64>(&GO, Lies(2), One(7)),
        b"*6\r\n$4\r\nEVAL\r\n$2\r\ngo\r\n$1\r\n2\r\n$1\r\nk\r\n$2\r\n-1\r\n$1\r\n7\r\n",
    )?;
    for told in [1, 3] {
        let mut bytes = [0; 64];
        let mut out = write::Window::new(&mut bytes);
        assert_eq!(
            redis::Command::raw::<()>("X", Lies(told)).write(&mut out),
            Err(redis::Error::Words {
                told: told + 1,
                written: 3
            })
        );
    }
    Ok(())
}

#[test]
fn split() {
    let mut bytes = [0; 96];
    let mut out = write::Window::new(&mut bytes);
    let script = command::eval::<()>(&GO, Lies(1), Lies(3));
    assert_eq!(
        script.write(&mut out),
        Err(redis::Error::Words {
            told: 1,
            written: 2
        })
    );
}

#[test]
fn overflow() {
    let mut bytes = [0; 96];
    let mut out = write::Window::new(&mut bytes);
    let script = command::eval::<()>(&GO, Lies(usize::MAX), ());
    assert_eq!(
        script.write(&mut out),
        Err(redis::Error::Words {
            told: usize::MAX,
            written: 2
        })
    );
}

#[test]
fn trailing() {
    assert_eq!(
        redis::Command::<(), i64>::read(b":7\r\n:8\r\n"),
        Err(redis::Error::Form {
            wanted: "one reply",
            found: "trailing bytes"
        })
    );
}
