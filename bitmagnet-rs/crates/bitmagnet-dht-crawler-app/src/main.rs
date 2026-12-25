use bitmagnet_dht_crawler_app::{crawl, DhtCrawlerWriterAppConfig};
use bitmagnet_program::{run, Ended, Program, StopLimit};
use clap::Parser;

fn main() -> anyhow::Result<Ended> {
    bitmagnet_common::init_tracing();
    let projection = DhtCrawlerWriterAppConfig::parse().projection()?;
    let program = Program {
        name: "bitmagnet-dht-crawler",
        http: projection.http_listen_addr,
        start_within: projection.startup_timeout.duration(),
        stop: StopLimit::Whole(projection.shutdown_timeout.duration()),
    };
    Ok(run(program, async |start| {
        crawl(projection.crawler, start).await
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use clap::CommandFactory;

    use super::*;

    #[test]
    fn binary_help_contains_no_database_cli_or_secret_value_surface() {
        let command = DhtCrawlerWriterAppConfig::command();
        let arguments = command
            .get_arguments()
            .map(|argument| argument.get_id().as_str().to_owned())
            .collect::<BTreeSet<_>>();
        assert!(!arguments.iter().any(|argument| {
            argument.contains("postgres")
                || argument.contains("password")
                || argument.contains("dsn")
        }));
    }
}
