use cartel_sqlite::runtime::{self, Runtime};

pub(super) fn install() -> Result<Runtime, runtime::Error> {
    use runtime::raw::Permit;

    // SAFETY: main calls this once at process entry, before any worker or native SQLite use.
    Runtime::install(unsafe { Permit::exclusive() })
}
