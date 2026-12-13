use cartel_pg::{Config, ConfigError, ConfigField};
use dope_test::alloc::Tracker;
use o3::alloc;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn preparation() {
    let chars = 256 * size_of::<char>();
    for (value, repeats, costs) in [
        ("\u{c0}", 128, &[0, chars][..]),
        ("\u{2168}", 128, &[0, chars, chars + 256]),
        ("\u{ad}", 1, &[0]),
        ("A\u{0340}", 1, &[0]),
        ("\u{1d2c}", 1, &[0]),
        ("\u{0627}a\u{0627}", 1, &[0]),
    ] {
        for (allows, &bytes) in costs.iter().enumerate() {
            let user = "user".to_owned();
            let password = value.repeat(repeats);
            let database = "database".to_owned();
            let (error, [allocs, size, drops, _]) = Tracker::measure(|| {
                let _limit = (costs.len() > 1).then(|| Tracker::refuse(allows));
                Config::try_new(user, password, database).err()
            });
            let expected = (allows + 1 < costs.len())
                .then_some(ConfigError::Allocation(alloc::Error::Exhausted));
            assert_eq!(error, expected);
            assert_eq!([allocs, size, drops], [allows, bytes, allows + 3]);
        }
    }

    for (value, field) in [
        ("\u{c0}", ConfigField::Database),
        ("\u{c0}\0", ConfigField::Password),
    ] {
        let user = "user".to_owned();
        let password = value.to_owned();
        let database = "db\0".to_owned();
        let error = Tracker::fail_after(0, || Config::try_new(user, password, database)).err();
        assert_eq!(error, Some(ConfigError::Nul { field, position: 2 }));
    }
}
