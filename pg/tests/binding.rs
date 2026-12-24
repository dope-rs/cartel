pub mod common;

use dope_fiber::resource;

struct Ask;

#[dope_fiber::service]
impl Ask {
    async fn serve(
        &mut self,
        db: resource::Over<pg::Database<common::Ssl>, dope_tls::Rustls>,
    ) -> Result<bool, pg::Error> {
        common::Ssl::is_on().run(*db).await
    }
}

fn ask(port: u16, words: &str) -> Result<bool, String> {
    let config = common::Cluster::at(port, words);
    let end = config.run(Ask).map_err(|cause| cause.to_string())?;
    end.map_err(|error| error.to_string())
}

const PREFER: &str = "";
const REQUIRE: &str = "?channel_binding=require";
const DISABLE: &str = "?channel_binding=disable";

#[test]
fn bound() -> Result<(), common::Error> {
    use crate::common::Openssl;
    use dope_test::{Cert, Dir};
    use pg::login::Fault;
    use std::fs::write;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "binding");
    let openssl = Openssl(&dir);
    let other = Cert::new(&dir)?;
    let pss = [
        "-sigopt",
        "rsa_padding_mode:pss",
        "-sigopt",
        "rsa_pss_saltlen:digest",
    ];
    for (at, words) in [
        &Openssl::EC[..],
        &[&Openssl::EC[..], &["-sha384"]].concat(),
        &["-newkey", "rsa:2048", "-sha512"],
        &["-newkey", "rsa:2048", "-sha1"],
        &[&["-newkey", "rsa:2048", "-sha256"], &pss[..]].concat(),
    ]
    .into_iter()
    .enumerate()
    {
        use crate::common::Middle;
        let own = openssl.cert(&format!("own{at}"), words)?;
        let server = common::Cluster::secure(&own, &[])?;
        for how in [PREFER, REQUIRE, DISABLE] {
            assert_eq!(ask(server.port, how), Ok(true), "{words:?} {how}");
        }
        if at != 0 {
            continue;
        }
        let port = Middle::start(server.port, &other, false)?;
        for how in [PREFER, REQUIRE] {
            let Err(told) = ask(port, how) else {
                panic!("another certificate")
            };
            assert!(told.contains("channel binding check failed"), "{told}");
        }
        assert_eq!(ask(port, DISABLE), Ok(true), "told apart without a binding");
        let port = Middle::start(server.port, &other, true)?;
        let Err(struck) = ask(port, PREFER) else {
            panic!("the offer was struck")
        };
        assert!(struck.contains("channel binding negotiation"), "{struck}");
        assert_eq!(ask(port, REQUIRE), Err(Fault::Binding.to_string()));
        assert_eq!(ask(port, DISABLE), Ok(true));
    }
    let own = openssl.cert("ed", &["-newkey", "ed25519"])?;
    let server = common::Cluster::secure(&own, &[])?;
    for how in [PREFER, REQUIRE] {
        assert_eq!(ask(server.port, how), Err(Fault::Leaf.to_string()));
    }
    assert_eq!(ask(server.port, DISABLE), Ok(true));
    let list = dir.join("trust.conf");
    write(
        &list,
        "local all all trust\nhost all all 127.0.0.1/32 trust\n",
    )?;
    let server = common::Cluster::secure(&own, &[format!("--hba_file={}", list.display())])?;
    assert_eq!(ask(server.port, PREFER), Ok(true));
    assert_eq!(ask(server.port, REQUIRE), Err(Fault::Binding.to_string()));
    let server = common::Cluster::start("")?;
    assert_eq!(ask(server.port, PREFER), Ok(false));
    assert_eq!(ask(server.port, REQUIRE), Err(Fault::Binding.to_string()));
    Ok(())
}
