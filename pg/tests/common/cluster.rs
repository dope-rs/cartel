use crate::common::output;
use std::{io, process};

/// a PostgreSQL that ends with the thread that runs it, however that ends
pub struct Cluster {
    dir: dope_test::Dir,
    pub port: u16,
    options: Vec<String>,
    child: Option<process::Child>,
}

impl Cluster {
    pub fn start(ddl: &str) -> io::Result<Self> {
        Self::open(Vec::new(), ddl)
    }

    pub fn secure(cert: &dope_test::Cert, more: &[String]) -> io::Result<Self> {
        let mut options = vec![
            "--ssl=on".into(),
            format!("--ssl_cert_file={}", cert.cert.display()),
            format!("--ssl_key_file={}", cert.key.display()),
        ];
        options.extend_from_slice(more);
        Self::open(options, "")
    }

    fn open(options: Vec<String>, ddl: &str) -> io::Result<Self> {
        let mut own = Self {
            dir: dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "pg"),
            port: 0,
            options,
            child: None,
        };
        let mut init = process::Command::new("initdb");
        init.args(["--auth-local=trust", "--auth-host=scram-sha-256"])
            .args(["--no-sync", "--no-locale", "-E", "UTF8", "-U", "postgres"])
            .arg("-D")
            .arg(&*own.dir);
        output::of(&mut init)?;
        let mut last = Ok(());
        for _ in 0..8 {
            use dope_test::Server;
            let [addr] = Server::free()?;
            own.port = addr.port();
            last = own.run();
            if last.is_ok() {
                break;
            }
        }
        last?;
        own.sql("ALTER USER postgres PASSWORD 'path'")?;
        own.sql(ddl)?;
        Ok(own)
    }

    pub fn run(&mut self) -> io::Result<()> {
        use crate::common::output::fault;
        use std::{
            io::{BufRead as _, BufReader},
            process::Stdio,
        };
        let mut command = process::Command::new("setpriv");
        command
            .args(["--pdeathsig", "INT", "postgres", "--logging_collector=off"])
            .args(["-F", "-h", "127.0.0.1", "-p", &self.port.to_string(), "-D"])
            .arg(&*self.dir)
            .arg("-k")
            .arg(&*self.dir)
            .args(&self.options)
            .stderr(Stdio::piped());
        let child = command.spawn();
        let mut child = child.map_err(|why| fault(&command, why))?;
        let log = child.stderr.take().expect("piped");
        let mut told = String::new();
        for line in BufReader::new(log).lines() {
            let line = line?;
            if line.ends_with("database system is ready to accept connections") {
                self.child = Some(child);
                return Ok(());
            }
            told += &line;
            told += "\n";
        }
        child.wait()?;
        Err(io::Error::other(format!("postgres: {told}")))
    }

    pub fn stop(&mut self) -> io::Result<()> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        let mut kill = process::Command::new("kill");
        output::of(kill.args(["-INT", &child.id().to_string()]))?;
        let end = child.wait()?;
        if end.success() {
            Ok(())
        } else {
            Err(io::Error::other(format!("postgres: {end}")))
        }
    }

    pub fn psql(&self) -> process::Command {
        let mut psql = process::Command::new("psql");
        psql.args(["-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-U"])
            .args(["postgres", "-d", "postgres", "-p", &self.port.to_string()])
            .arg("-h")
            .arg(&*self.dir);
        psql
    }

    pub fn sql(&self, text: &str) -> io::Result<String> {
        output::of(self.psql().args(["-c", text]))
    }

    pub fn config(&self) -> pg::Config {
        Self::at(self.port, "")
    }

    /// who asks at `port`, with `words` behind the address
    pub fn at(port: u16, words: &str) -> pg::Config {
        use std::str::FromStr as _;
        let url = format!("postgres://postgres:path@127.0.0.1:{port}{words}");
        let Ok(config) = pg::Config::from_str(&url);
        config
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        use std::thread::panicking;
        let end = self.stop();
        assert!(end.is_ok() || panicking(), "{end:?}");
    }
}
