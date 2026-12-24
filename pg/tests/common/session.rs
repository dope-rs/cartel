use crate::common;
use std::{
    io::{self, BufRead as _, Write as _},
    process,
};

pub struct Session {
    child: process::Child,
    input: process::ChildStdin,
    output: io::BufReader<process::ChildStdout>,
}

impl Session {
    pub fn open(server: &common::Cluster) -> io::Result<Self> {
        use std::process::Stdio;
        let mut psql = server.psql();
        psql.stdin(Stdio::piped());
        psql.stdout(Stdio::piped());
        let mut child = psql.spawn()?;
        let input = child.stdin.take().expect("piped");
        let output = child.stdout.take().expect("piped");
        Ok(Self {
            child,
            input,
            output: io::BufReader::new(output),
        })
    }

    pub fn ask(&mut self, sql: &str) -> io::Result<String> {
        const END: &str = "-- this is all";
        writeln!(self.input, "{sql};\n\\echo {END}")?;
        let mut told = String::new();
        loop {
            let at = told.len();
            if self.output.read_line(&mut told)? == 0 {
                use std::io::Error;
                return Err(Error::other(format!("psql ended at {sql}")));
            }
            if told[at..].trim_end() == END {
                told.truncate(at.saturating_sub(1));
                return Ok(told);
            }
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        use std::thread::panicking;
        let end = self.child.kill().and_then(|()| self.child.wait());
        assert!(end.is_ok() || panicking(), "{end:?}");
    }
}
