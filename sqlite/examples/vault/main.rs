use cartel_example::Cli;
use cartel_sqlite::{
    Budget, Busy, Cache, Limits, Lookaside, Memory, Parameters, Program, Progress, Results, Scan,
    Work, sql::Cursor as _,
};
use clap::{Command, arg, value_parser};
use dope_core::{
    dope_sys::io::reactor::event,
    driver::{life::domain, settings::Config},
    ring::{Engine, Spec},
};
use dope_fiber::{fiber, session::Drive as _};
use dope_manifold::timing::Throughput;
use std::{fmt::Debug, num::NonZero, path::PathBuf, time::Duration};

mod sealed;

const FROM_ZERO: &[&str] = &[
    "CREATE TABLE item (id INTEGER PRIMARY KEY, lookup_key INTEGER NOT NULL)",
    "CREATE UNIQUE INDEX item_by_key ON item (lookup_key)",
];

cartel_sqlite::sqlite_database! {
    #[catalog(version = 1, from_zero = FROM_ZERO)]
    struct Vault;

    #[table("item")]
    struct Item { pub id: i64, pub lookup_key: i64 }

    impl Item {
        pub fn add(id: i64, key: i64) {
            Self::insert(|row| {
                row.id = id;
                row.lookup_key = key;
            })
        }

        pub fn keys() -> cartel_sqlite::Rows<(i64, i64)> {
            Self::select(|row| (row.id, row.lookup_key)).order_by(|row| row.id).cursor()
        }

        pub fn id_for(key: i64) -> i64 {
            Self::filter(|row| row.lookup_key == key)
                .select(|row| row.id)
                .value()
        }
    }
}

struct Input {
    database: PathBuf,
    action: Action,
}

enum Action {
    Add { id: i64, key: i64 },
    Get { key: i64 },
    List,
}

fn input() -> Input {
    let id = arg!(<ID>).value_parser(value_parser!(i64));
    let key = || arg!(<KEY>).value_parser(value_parser!(i64));
    let mut args = Command::new("cartel-sqlite")
        .arg(arg!(<DATABASE>).value_parser(value_parser!(PathBuf)))
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("add").args([id, key()]))
        .subcommand(Command::new("get").arg(key()))
        .subcommand(Command::new("list"))
        .get_matches();
    let database = Cli::required(args.remove_one("DATABASE"));
    let (name, mut command) = Cli::required(args.remove_subcommand());
    let action = match name.as_str() {
        "add" => Action::Add {
            id: Cli::required(command.remove_one("ID")),
            key: Cli::required(command.remove_one("KEY")),
        },
        "get" => Action::Get {
            key: Cli::required(command.remove_one("KEY")),
        },
        "list" => Action::List,
        _ => unreachable!("command"),
    };
    Input { database, action }
}

fn message(error: impl Debug) -> String {
    format!("{error:?}")
}

fn main() -> Result<(), String> {
    let Input { database, action } = input();
    let plan = sealed::install()
        .map_err(message)?
        .open::<Vault>(database, LIMITS, MEMORY)
        .map_err(message)?;
    let mut place = domain::Place::default();
    let (result, cleanup) = plan
        .run(
            Config::for_profile::<Throughput>(),
            &mut place,
            &mut Report,
            |app| {
                let mut db = app.root_client().map_err(message)?;
                app.drive((), fiber!('_ => async move {
                match action {
                    Action::Add { id, key } => {
                        let tx = db.transaction().await.map_err(message)?;
                        let added = Item::add(&tx, id, key).await;
                        tx.finish(added).await.map_err(message)?;
                        Ok(None)
                    }
                    Action::List => {
                        let mut rows = Item::keys(&mut db);
                        while let Some((id, key)) = rows.next().await.map_err(message)? {
                            println!("{id} {key}");
                        }
                        Ok(None)
                    }
                    Action::Get { key } => Item::id_for(&db, key).await.map(Some).map_err(message),
                }
            }))
            .map_err(message)?
            },
        )
        .map_err(|error| message(error.kind()))?;
    let result = result.map_err(|error| {
        let cause = error.cause();
        let output = match &error {
            domain::Error::Storage(_) => None,
            domain::Error::Close(state) => state.result().as_ref().ok(),
            domain::Error::Retired { result, .. } => result.as_ref().ok(),
        };
        format!("runtime {cause:?}, operation {output:?}, completion {cleanup:?}")
    })?;
    if let Err(failure) = cleanup {
        return Err(format!("operation {result:?}, completion {failure:?}"));
    }
    if let Some(id) = result.map_err(message)?? {
        println!("{id}");
    }
    Ok(())
}

struct Report;

impl event::Report for Report {
    type Event = <Engine as Spec>::Reported;

    fn report(&mut self, event: Self::Event) {
        if !matches!(event, event::Reclaimed::Shutdown) {
            eprintln!("{event:?}");
        }
    }
}

const LIMITS: Limits = Limits {
    parameters: Parameters {
        items: 2,
        bytes: 16,
    },
    scan: Scan {
        rows: 1024,
        row_bytes: 1024,
    },
    program: Program::new(NonZero::<u32>::MIN.saturating_add(9_999)),
    work: Work::uniform(Budget {
        progress: Progress::new(NonZero::<u64>::MIN.saturating_add(999)),
        busy: Busy {
            window: Duration::from_secs(1),
            interval: Duration::from_millis(1),
            retries: NonZero::<u32>::MIN.saturating_add(99),
        },
    }),
};

const MEMORY: Memory = Memory {
    cache: Cache {
        main_bytes: 1 << 20,
        temporary_bytes: 1 << 20,
    },
    statement_bytes: 128 << 10,
    results: Results {
        rows: 1,
        bytes: 1024,
    },
    lookaside: Lookaside::DISABLED,
};
