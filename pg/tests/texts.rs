pub mod common;

/// PostgreSQL takes each text that the macros write, as the tables of `cartel-gen` hold them
#[test]
fn texts() -> Result<(), common::Error> {
    use crate::common::Cluster;
    let server = Cluster::start(
        "CREATE TABLE data(n int PRIMARY KEY,s text,a int[],j jsonb,day date,at time);
         CREATE TABLE kinds(short smallint,int int,long bigint,real real,double double precision);
         CREATE FUNCTION pay(int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
    )?;
    let mut all = String::new();
    for line in include_str!("../../gen/tests/post.sql").lines() {
        let (_, text) = line.split_once(": ").expect("a name");
        // of arrays the driver has to say what they hold
        let types = if text.contains("UNNEST") {
            "(int[],text[])"
        } else {
            ""
        };
        all += &format!("PREPARE x{types} AS {text};\nDEALLOCATE x;\n");
    }
    server.sql(&all)?;
    Ok(())
}
