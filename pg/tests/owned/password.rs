use cartel_pg::{Config, ConfigError, ConfigField};
use dope_test::alloc::Tracker;
use o3::alloc;

#[test]
fn counts_alloc() {
    let chars = 256 * size_of::<char>();
    for (val, repeats, costs) in [
        ("\u{c0}", 128, &[0, chars][..]),
        ("\u{2168}", 128, &[0, chars, chars + 256]),
        ("\u{ad}", 1, &[0]),
        ("A\u{0340}", 1, &[0]),
        ("\u{1d2c}", 1, &[0]),
        ("\u{0627}a\u{0627}", 1, &[0]),
    ] {
        for (allows, &bytes) in costs.iter().enumerate() {
            let user = "user".to_owned();
            let password = val.repeat(repeats);
            let db = "database".to_owned();
            let (error, [allocs, size, drops, _]) = Tracker::measure(|| {
                let _limit = (costs.len() > 1).then(|| Tracker::refuse(allows));
                Config::try_new(user, password, db).err()
            });
            let expected = (allows + 1 < costs.len())
                .then_some(ConfigError::Allocation(alloc::Error::Exhausted));
            assert_eq!(error, expected);
            assert_eq!([allocs, size, drops], [allows, bytes, allows + 3]);
        }
    }

    for (val, field) in [
        ("\u{c0}", ConfigField::Database),
        ("\u{c0}\0", ConfigField::Password),
    ] {
        let user = "user".to_owned();
        let password = val.to_owned();
        let db = "db\0".to_owned();
        let error = Tracker::fail_after(0, || Config::try_new(user, password, db)).err();
        assert_eq!(error, Some(ConfigError::Nul { field, position: 2 }));
    }
}
