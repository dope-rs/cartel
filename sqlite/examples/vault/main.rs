use cartel_sqlite::{
    Budget, Busy, Cache, Limits, Lookaside, Memory, OpenOptions, Parameters, Program, Progress,
    Results, Scan, Work, open,
};
use clap::{Arg, Command, arg, value_parser};
use dope_core::{
    dope_sys::{io::reactor::event, table::token::host},
    driver::{retained::flight::Arena, settings::claim},
    executor::{Build as _, session::PROPAGATE},
};
use dope_fiber::{dope, fiber};
use dope_manifold::timing::Throughput;
use std::{fmt::Debug, num::NonZero, path::PathBuf, time::Duration};

mod ffi;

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

        pub fn id_for(key: i64) -> i64 {
            Self::filter(|row| row.lookup_key == key)
                .select(|row| row.id)
                .value()
        }
    }
}

enum Action {
    Add { id: i64, key: i64 },
    Get { key: i64 },
}

fn input() -> Result<(PathBuf, Action), String> {
    let number = |argument: Arg| argument.value_parser(value_parser!(i64));
    let mut args = Command::new("cartel-sqlite")
        .arg(
            Arg::new("DATABASE")
                .required(true)
                .value_parser(value_parser!(PathBuf)),
        )
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(Command::new("add").args([number(arg!(<ID>)), number(arg!(<KEY>))]))
        .subcommand(Command::new("get").arg(number(arg!(<KEY>))))
        .get_matches();
    let database = args.remove_one("DATABASE").ok_or("missing database")?;
    let (name, mut args) = args.remove_subcommand().ok_or("missing command")?;
    let key = args.remove_one("KEY").ok_or("missing key")?;
    let action = match name.as_str() {
        "add" => Action::Add {
            id: args.remove_one("ID").ok_or("missing id")?,
            key,
        },
        "get" => Action::Get { key },
        _ => return Err(name),
    };
    Ok((database, action))
}

fn message(error: impl Debug) -> String {
    format!("{error:?}")
}

fn main() -> Result<(), String> {
    let (database, action) = input()?;
    let runtime = ffi::install().map_err(message)?;
    let plan = OpenOptions::new()
        .open(runtime, database)
        .map_err(message)?
        .plan::<Vault>(LIMITS, MEMORY)
        .map_err(message)?;
    let layout = claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(message)?;
    let mut cleanup = open::Completion::new();
    let result = ().run(layout, plan, &mut cleanup, &mut Report, |cleanup, storage, core| {
        let db = core.drive(storage.pinned().install(cleanup)).map_err(message)?.map_err(message)?;
        PROPAGATE.run(core, db, |app| {
            let mut conn = app.root_client().map_err(message)?;
            let (mut db, _) = conn.split();
            app.drive(fiber!('_ => async move {
                match action {
                    Action::Add { id, key } => {
                        let mut tx = db.transaction().await.map_err(message)?;
                        let added = Item::add(&mut tx, id, key).await;
                        tx.finish(added).await.map_err(message)?;
                        Ok(None)
                    }
                    Action::Get { key } => Item::id_for(&mut db, key).await.map(Some).map_err(message),
                }
            })).map_err(message)?
        }).map_err(message)?
    }, |result| result.map_err(message).and_then(|output| output));
    match (result, cleanup.take()) {
        (Ok(value), Ok(())) => {
            if let Some(id) = value {
                println!("{id}");
            }
            Ok(())
        }
        (Err(error), Ok(())) => Err(error),
        (outcome, Err(failure)) => Err(format!("operation {outcome:?}, completion {failure:?}")),
    }
}

struct Report;

impl event::Report for Report {
    type Event = <Arena as host::raw::Drain>::Reported;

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
        rows: 1,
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
    sqlite_bytes: 4 << 20,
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
