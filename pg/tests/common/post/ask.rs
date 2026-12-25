#[derive(pg::Table)]
#[table("t")]
pub struct Ask {
    pub id: i64,
}

#[pg::queries(most = 200_000)]
impl Ask {
    pub fn read(id: i64) -> Vec<String> {
        "SELECT x FROM t WHERE id = $1"
    }

    pub fn one(id: i64) -> String {
        "SELECT x FROM t WHERE id = $1"
    }

    pub fn long(id: i64, text: &str) -> Vec<String> {
        "SELECT x FROM t WHERE id = $1 AND x < $2"
    }

    pub fn flow(id: i64) -> Stream<String> {
        "SELECT x FROM t WHERE id = $1"
    }

    pub fn put(id: i64) -> u64 {
        "DELETE FROM t WHERE id = $1"
    }

    /// always read before it is kept
    pub fn look(id: i64) -> Option<String> {
        "WITH a AS (DELETE FROM t WHERE id = $1 RETURNING x) SELECT x FROM a"
    }

    /// read before it is kept, unless the login proves that `id` is a key
    pub fn sure(id: i64) -> Option<String> {
        "DELETE FROM t WHERE id = $1 RETURNING x"
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum What {
    Read,
    One,
    Long,
    Flow,
    Put,
    Look,
    Sure,
    Both,
}

impl What {
    pub const ALL: [Self; 8] = [
        Self::Read,
        Self::One,
        Self::Long,
        Self::Flow,
        Self::Put,
        Self::Look,
        Self::Sure,
        Self::Both,
    ];

    /// the name by which a write is told that may have been done
    pub(super) const fn name(self) -> Option<&'static str> {
        match self {
            Self::Put => Some("Ask.put"),
            Self::Look => Some("Ask.look"),
            Self::Sure => Some("Ask.sure"),
            _ => None,
        }
    }
}
