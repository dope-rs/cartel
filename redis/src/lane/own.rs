use crate::{lane, store};

/// what a worker keeps for its connections: how they begin, and what its caches are told
pub struct Own {
    pub(crate) login: lane::Hello,
    pub(crate) told: store::Told,
}

impl Own {
    pub(crate) fn new(login: lane::Hello) -> Self {
        let told = store::Told::default();
        Self { login, told }
    }
}
