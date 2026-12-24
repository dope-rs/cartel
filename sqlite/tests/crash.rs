use std::{path, process};

#[derive(clap::Parser)]
struct Args {
    #[arg(long)]
    file: Option<path::PathBuf>,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
    rest: Vec<String>,
}

#[derive(sqlite::Table)]
#[table("t")]
struct Row {
    id: usize,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &["CREATE TABLE t(id INTEGER PRIMARY KEY)"])])]
impl Row {
    fn put() -> usize {
        "INSERT INTO t DEFAULT VALUES RETURNING id"
    }

    fn all() -> Vec<usize> {
        "SELECT id FROM t ORDER BY id"
    }

    fn check() -> String {
        "SELECT integrity_check FROM pragma_integrity_check"
    }
}

struct Writer;

#[dope_fiber::service]
impl Writer {
    async fn serve(&mut self, db: sqlite::Database<Row>) -> sqlite::Error {
        loop {
            match Row::put().run(db).await {
                Ok(id) => println!("{id}"),
                Err(error) => return error,
            }
        }
    }
}

struct Child {
    process: process::Child,
    told: usize,
}

impl Child {
    fn new(file: &path::Path) -> Self {
        use std::{
            env::current_exe,
            process::{Command, Stdio},
        };
        let mut command = Command::new(current_exe().expect("this test"));
        command.arg("--file").arg(file);
        command.stdout(Stdio::piped());
        let process = command.spawn().expect("a writer");
        Self { process, told: 0 }
    }

    fn killed(mut self, count: usize, journal: &path::Path) -> usize {
        use std::io::{BufRead as _, BufReader};
        let pipe = self.process.stdout.take().expect("a pipe");
        for line in BufReader::new(pipe).lines() {
            self.told = line.expect("a line").parse().expect("a row");
            if self.told == count {
                use std::{thread::sleep, time::Duration};
                while !journal.exists() {
                    use std::thread::yield_now;
                    yield_now();
                }
                sleep(Duration::from_micros(500) * (count % 16) as u32);
                self.process.kill().expect("alive");
            }
        }
        self.process.wait().expect("gone");
        self.told
    }
}

fn main() {
    use clap::Parser as _;
    use dope_test::Dir;
    use sqlite::Config;
    let args = Args::parse();
    if let Some(file) = args.file {
        panic!("{:?}", Config::from(file).run(Writer));
    }
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "crash");
    let (file, journal) = (dir.join("crash.db"), dir.join("crash.db-journal"));
    let (mut kept, mut torn) = (0, 0);
    for _ in 0..16 {
        let told = Child::new(&file).killed(kept + 5, &journal);
        torn += u32::from(journal.exists());
        let stage = Config::from(file.clone()).stage::<Row>().expect("whole");
        assert_eq!(Row::check().run(&stage).expect("a check"), "ok");
        let rows = Row::all().run(&stage).expect("rows");
        kept = rows.len();
        assert!(rows.into_iter().eq(1..=kept));
        assert!(kept == told || kept == told + 1, "{told} told, {kept} kept");
    }
    assert!(torn > 0, "none died inside of a commit");
    println!("crash: 16 writers killed, {torn} inside of a commit, {kept} rows kept");
}
