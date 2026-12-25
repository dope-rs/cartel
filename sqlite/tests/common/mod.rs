pub mod near;
pub mod shop;

type End = Result<(), sqlite::Error>;

/// a folder that goes with the test, and a file in it
pub(crate) fn file(tag: &str) -> (dope_test::Dir, sqlite::Config) {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), tag);
    let config = sqlite::Config::from(dir.join("x.db"));
    (dir, config)
}

/// a worker of its own
pub struct Side<T>(pub sqlite::Config, pub T);

impl<S, T> Side<T>
where
    S: sqlite::Catalog,
    T: dope_fiber::Service<Input = sqlite::Database<S>, Output = End> + Send,
{
    fn run(self) -> End {
        self.0.run(self.1).expect("worker")
    }

    pub fn beside(self, other: Self) -> End {
        use std::thread::scope;
        scope(|scope| {
            let first = scope.spawn(|| self.run());
            other.run()?;
            first.join().expect("a thread")
        })
    }
}
