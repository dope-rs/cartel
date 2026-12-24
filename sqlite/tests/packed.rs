use std::{io, path};

const TAKEN: &str = r#"
[package]
name = "taken"
edition = "2024"
[workspace]
[dependencies]
cartel-sqlite = "*"
[patch.crates-io]
"#;

const PACK: [&str; 5] = [
    "package",
    "--no-verify",
    "--allow-dirty",
    "--exclude-lockfile",
    "--target-dir",
];

const MAIN: &str = r#"
#[derive(sqlite::Table)]
struct Item {
    id: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &["CREATE TABLE items(id INTEGER PRIMARY KEY)"])])]
impl Item {
    fn insert(item: &Item) {
        Item::insert(item)
    }

    fn count() -> i64 {
        "SELECT count(*) FROM items"
    }
}

fn main() -> Result<(), sqlite::Error> {
    let _ = std::fs::remove_file("items.db");
    let config = sqlite::Config::from(std::path::PathBuf::from("items.db"));
    let stage = config.stage::<Item>()?;
    Item::insert(&Item { id: 7 }).run(&stage)?;
    println!("{} in the file", Item::count().run(&stage)?);
    stage.commit()
}
"#;

fn run(name: &str, words: &[&str], at: &path::Path) -> io::Result<String> {
    use std::process::Command;
    let mut command = Command::new(name);
    let out = command.args(words).current_dir(at).output()?;
    let told = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{name} {words:?}: {told}");
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// the crates as `cargo package` packs them, in a program that states nothing about SQLite
#[test]
fn packed() -> io::Result<()> {
    use std::{
        env::var_os,
        fs::{create_dir_all, read_to_string, write},
    };
    let flags = var_os("LIBSQLITE3_FLAGS");
    assert!(flags.is_none(), "a user is not told of {flags:?}");
    let home = path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = home.join("..").canonicalize()?;
    let table = read_to_string(root.join("Cargo.toml"))?;
    let dir = path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("packed");
    create_dir_all(dir.join("src"))?;
    let mut manifest = String::from(TAKEN);
    for line in table.lines().filter(|line| line.contains("path = \"../")) {
        manifest += &line.replace("path = \"..", &format!("path = \"{}/..", root.display()));
        manifest.push('\n');
    }
    let at = dir.to_str().expect("a plain path");
    for name in ["cartel-gen", "cartel-core", "cartel-sqlite"] {
        run(
            env!("CARGO"),
            &[&PACK[..], &[at, "-p", name]].concat(),
            &root,
        )?;
        let whole = format!("{name}-{}", env!("CARGO_PKG_VERSION"));
        run("tar", &["-xmf", &format!("package/{whole}.crate")], &dir)?;
        manifest += &format!("{name} = {{ path = \"{whole}\" }}\n");
    }
    write(dir.join("Cargo.toml"), manifest)?;
    write(dir.join("src/main.rs"), MAIN)?;
    let build = dir.join("../..").canonicalize()?;
    let build = build.to_str().expect("a plain path");
    let words = ["run", "--offline", "--target-dir", build];
    assert_eq!(run(env!("CARGO"), &words, &dir)?, "1 in the file\n");
    Ok(())
}
