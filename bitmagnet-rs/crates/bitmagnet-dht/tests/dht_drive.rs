//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/dht_limits.spock` with the
//! real limiters of this crate.
//! `docs/dev/rust-rewrite/spec/drive-dht.sh` starts it.
//!
//! Nothing here touches the network, and time passes only when spock says so.

#[path = "drive/limits.rs"]
mod limits;
#[path = "drive/protocol.rs"]
mod protocol;

type Outcome<T> = Result<T, Box<dyn std::error::Error>>;

fn main() -> Outcome<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["answers", bug @ ..] => protocol::answer(&mut limits::Answers::new(bug)?),
        ["sent-queries", bug @ ..] => protocol::answer(&mut limits::SentQueries::new(bug)?),
        // `cargo test` runs this too, with arguments of its own or none.
        _ => {
            println!("run by spock test, see docs/dev/rust-rewrite/spec/drive-dht.sh");
            Ok(())
        }
    }
}
