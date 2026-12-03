pub const COMMANDS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)",
    "INSERT INTO items (id) VALUES (0)",
];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Db;
    const INSERT_ITEM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const COUNT_ITEMS: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM items",
        parameters: 0,
        columns: 1,
    };
}
