#[derive(pg::Table)]
#[table("pg_stat_ssl")]
pub struct Ssl {
    pub ssl: bool,
}

#[pg::queries(most = 1 << 20)]
impl Ssl {
    pub fn is_on() -> bool {
        "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
    }

    pub fn size(data: &[u8]) -> i32 {
        "SELECT octet_length($1)"
    }

    /// rows in which messages of the protocol lie, `n` times two of them
    pub fn list() -> Vec<Vec<u8>> {
        "SELECT decode(repeat('5a0000000549440000000a0001ffffffff', n), 'hex')
         FROM unnest(ARRAY[60, 1000, 5000, 20000, 1, 4000]) n"
    }
}
