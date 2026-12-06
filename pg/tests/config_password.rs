use cartel_pg::{Config, ConfigError, ConfigField};
use dope_test::alloc::Tracker;
use o3::alloc;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn password_failures() {
    let chars = 256 * size_of::<char>();
    for (value, costs) in [
        ("\u{c0}", &[0, chars][..]),
        ("\u{2168}", &[0, chars, chars + 256]),
    ] {
        for (allows, &bytes) in costs.iter().enumerate() {
            let user = "user".to_owned();
            let password = value.repeat(128);
            let database = "database".to_owned();
            let (error, activity) = Tracker::activity(|| {
                Tracker::fail_after(allows, || Config::new(user, password, database)).err()
            });
            let expected = (allows + 1 < costs.len())
                .then_some(ConfigError::Allocation(alloc::Error::Exhausted));
            assert_eq!(error, expected);
            assert_eq!(activity.allocations, allows);
            assert_eq!(activity.allocated_bytes, bytes);
            assert_eq!(activity.deallocations, allows + 3);
        }
    }

    for (value, field) in [
        ("\u{c0}", ConfigField::Database),
        ("\u{c0}\0", ConfigField::Password),
    ] {
        let user = "user".to_owned();
        let password = value.to_owned();
        let database = "db\0".to_owned();
        let error = Tracker::fail_after(0, || Config::new(user, password, database)).err();
        assert_eq!(error, Some(ConfigError::Nul { field, position: 2 }));
    }
}

#[test]
fn no_alloc_fallback() {
    for password in ["\u{ad}", "A\u{0340}", "\u{1d2c}", "\u{0627}a\u{0627}"] {
        let user = "user".to_owned();
        let password = password.to_owned();
        let database = "database".to_owned();
        let (error, count) = Tracker::count(|| Config::new(user, password, database).err());
        assert_eq!((error, count), (None, 0));
    }
}
