use std::path;

#[derive(sqlite::Table)]
pub struct Item {
    id: i64,
    text: String,
}

const STEPS: &[&str] = &[
    "CREATE TABLE items(id INTEGER PRIMARY KEY, text TEXT NOT NULL)",
    "WITH RECURSIVE n(id) AS (VALUES(1) UNION ALL SELECT id + 1 FROM n WHERE id < 1000)
     INSERT INTO items SELECT id, hex(zeroblob(200)) FROM n",
];

#[sqlite::queries(user_version = 1, migrations = &[(0, STEPS)])]
impl Item {
    fn size() -> i64 {
        "SELECT sum(length(text)) FROM items"
    }
}

/// who is there when a file is opened for the first time
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Case {
    Alone,
    Worker,
    Twice,
    Thread,
    Taken,
    Address,
}

#[derive(clap::Parser)]
struct Args {
    #[arg(long, requires = "dir")]
    case: Option<Case>,
    #[arg(long)]
    dir: Option<path::PathBuf>,
}

/// the most that SQLite has counted: bytes of memory, and bytes of pages outside of a cache's one piece
fn counted() -> [i64; 2] {
    use libsqlite3_sys::{SQLITE_STATUS_MEMORY_USED, SQLITE_STATUS_PAGECACHE_OVERFLOW};
    [SQLITE_STATUS_MEMORY_USED, SQLITE_STATUS_PAGECACHE_OVERFLOW].map(|what| {
        let (mut now, mut most) = (0, 0);
        // SAFETY: both places stand for the call
        let code = unsafe {
            use libsqlite3_sys::sqlite3_status64;
            sqlite3_status64(what, &mut now, &mut most, 0)
        };
        assert_eq!(code, 0);
        most
    })
}

struct Worker;

#[dope_fiber::service]
impl Worker {
    async fn serve(&mut self, db: sqlite::Database<Item>) -> Result<i64, sqlite::Error> {
        Item::size().run(db).await
    }
}

impl Case {
    const SIZE: i64 = 400_000;
    const PAGE: i64 = 4096;

    fn look(self, dir: &path::Path) {
        let size = |name: &str| {
            let stage = sqlite::Config::from(dir.join(name)).stage::<Item>();
            let stage = stage.expect("a stage");
            assert_eq!(Item::size().run(&stage).expect("rows"), Self::SIZE);
            stage
        };
        match self {
            Self::Alone => drop(size("a.db")),
            Self::Worker => {
                let config = sqlite::Config::from(dir.join("a.db"));
                let end = config.run(Worker).expect("a worker");
                assert_eq!(end.expect("rows"), Self::SIZE);
            }
            Self::Twice => drop((size("a.db"), size("b.db"))),
            Self::Thread => {
                use std::thread::scope;
                scope(|scope| {
                    use std::sync::mpsc::channel;
                    let (stay, go) = channel::<()>();
                    scope.spawn(move || go.recv());
                    drop(size("a.db"));
                    drop(stay);
                });
            }
            Self::Taken => {
                // SAFETY: anybody may start SQLite at any time
                let code = unsafe {
                    use libsqlite3_sys::sqlite3_initialize;
                    sqlite3_initialize()
                };
                assert_eq!(code, 0);
                drop(size("a.db"));
            }
            // where names may be addresses, that of a file is still a name
            Self::Address => {
                use std::env::set_current_dir;
                // SAFETY: nobody has used SQLite in this process yet
                let code = unsafe {
                    use libsqlite3_sys::{SQLITE_CONFIG_URI, sqlite3_config};
                    sqlite3_config(SQLITE_CONFIG_URI, 1)
                };
                assert_eq!(code, 0);
                set_current_dir(dir).expect("a directory");
                let name = path::PathBuf::from("file:plain?mode=memory");
                let stage = sqlite::Config::from(name.clone()).stage::<Item>();
                assert_eq!(
                    Item::size().run(&stage.expect("a stage")).expect("rows"),
                    Self::SIZE
                );
                assert!(name.is_file(), "another file was opened");
            }
        }
        let [memory, pages] = counted();
        let is_right = match self {
            Self::Thread | Self::Taken => memory > Self::SIZE && pages > 64 * Self::PAGE,
            // each B-tree takes a page to work on outside of its cache, whatever the piece is
            _ => memory == 0 && pages < 16 * Self::PAGE,
        };
        assert!(is_right, "{self:?}: {memory} bytes, {pages} of pages");
    }
}

fn main() {
    use clap::{Parser as _, ValueEnum as _};
    use dope_test::Dir;
    let args = Args::parse();
    if let (Some(case), Some(dir)) = (args.case, args.dir) {
        return case.look(&dir);
    }
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "alone");
    for name in ["a.db", "b.db"] {
        let stage = sqlite::Config::from(dir.join(name)).stage::<Item>();
        stage.expect("a stage").commit().expect("a table");
    }
    for case in Case::value_variants() {
        use std::{env::current_exe, process::Command};
        let name = case.to_possible_value().expect("a name");
        let mut child = Command::new(current_exe().expect("this program"));
        let child = child.arg("--dir").arg(&*dir);
        let end = child.args(["--case", name.get_name()]).status();
        assert!(end.expect("a child").success(), "{case:?}");
    }
    println!("alone: {} programs", Case::value_variants().len());
}
