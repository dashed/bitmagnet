//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/torznab_newest.spock`
//! with the real Torznab server. `docs/dev/rust-rewrite/spec/drive-torznab-newest.sh` starts it.
//!
//! What is real: the server, in a process of its own, with a database role that may only read, and
//! PostgreSQL. The torrents are read back from PostgreSQL, the pages from the XML, and whether
//! something was left out from the server's metric and its log.

#[allow(dead_code)] // The other driver needs more of it.
mod support;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use sqlx::PgPool;
use support::{answer_spock, args_of_spock, get, hash, hex, in_a_place, items, Run, Server};

/// The model's first date, in epoch seconds.
const BEGIN: i64 = 1_700_000_000;
const DAY: i64 = 86_400;
const WORD: &str = "nebula";
const COUNTER: &str = "torznab_searches_with_hits_left_out_total ";

fn main() -> Result<()> {
    let Some(mut given) = args_of_spock()? else {
        return Ok(());
    };
    let mut take = |name: &str| -> Result<i64> {
        let value = given.remove(name).with_context(|| format!("no {name}="))?;
        Ok(value.parse()?)
    };
    let (torrents, page, ranked) = (take("torrents")?, take("page")?, take("ranked")?);
    ensure!(given.is_empty(), "unknown arguments {given:?}");
    in_a_place(async |place, pool| {
        add_newer_ones_without_the_word(pool).await?;
        // Some searches are done before the second statement begins, and in some that one is faster.
        let options = [
            format!("--search-ranked-hits={ranked}"),
            "--search-second-after=1ms".to_owned(),
        ];
        let server = Server::start(place, pool, 3, &options).await?;
        answer_spock(async || {
            let drive = Drive {
                pool: pool.clone(),
                server: &server,
                page,
                films_only: false,
                answers: BTreeMap::new(),
                counted: BTreeSet::new(),
            };
            for torrent in 0..torrents {
                drive.remove(torrent).await?;
            }
            for torrent in 0..torrents - 1 {
                drive.write(torrent, 0, torrent % 2, true).await?;
            }
            Ok(drive)
        })
        .await
    })
}

/// They match no search here, so they may not take the place of a torrent that does.
async fn add_newer_ones_without_the_word(pool: &PgPool) -> Result<()> {
    sqlx::query(
        "WITH added AS ( \
             INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             SELECT decode(md5(n::text) || '00000000', 'hex'), 'other', 1, false, now(), now() \
             FROM generate_series(1, 9) n RETURNING info_hash) \
         INSERT INTO torrent_contents \
             (info_hash, content_type, languages, size, tsv, published_at, created_at, updated_at) \
         SELECT info_hash, 'movie', '[]', 1, 'comet:1A', now(), now(), now() FROM added",
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// How many searches the server counted that left something out.
async fn left_out_so_far(server: &Server) -> Result<i64> {
    let metrics = get(server.metrics_port, "/metrics".to_owned()).await?.body;
    let count = metrics.lines().find_map(|line| line.strip_prefix(COUNTER));
    Ok(count.context("no such metric")?.parse()?)
}

struct Drive<'a> {
    pool: PgPool,
    server: &'a Server,
    page: i64,
    films_only: bool,
    answers: BTreeMap<i64, Value>,
    counted: BTreeSet<i64>,
}

impl Drive<'_> {
    async fn ask(&mut self, page: i64) -> Result<()> {
        let port = self.server.port;
        let (counted, said) = (
            left_out_so_far(self.server).await?,
            self.server.log()?.len(),
        );
        let path = format!(
            "/torznab/api?t=search&q={WORD}&limit={}&offset={}{}",
            self.page,
            page * self.page,
            if self.films_only { "&cat=2000" } else { "" },
        );
        let reply = get(port, path).await?;
        // A failure of the server is no answer that the model knows.
        ensure!(reply.status == 200, "{}: {}", reply.status, reply.body);
        let answer = if reply.body.contains("<error error=\"201\"") {
            json!("Error")
        } else {
            let found = items(&reply.body)?;
            let torrents = found.iter().map(|item| {
                let guid = item.get("guid").context("a guid")?;
                let torrent = i64::from_str_radix(guid.get(..2).context("a hash")?, 16)? - 16;
                ensure!(*guid == hex(torrent), "an unknown torrent {guid}");
                Ok(torrent)
            });
            json!({ "Page": torrents.collect::<Result<Vec<_>>>()? })
        };
        self.answers.insert(page, answer);
        let counted = left_out_so_far(self.server).await? - counted;
        let log = self.server.log()?.split_off(said);
        let said = log.matches("leaves out the older ones").count();
        ensure!(
            usize::try_from(counted)? == said,
            "counted {counted}, said {said}: {log}"
        );
        // The words are nobody else's business, so a line with them doesn't count.
        if said == 1 && !log.contains(WORD) {
            self.counted.insert(page);
        }
        Ok(())
    }

    fn forget_the_answers(&mut self) {
        self.answers.clear();
        self.counted.clear();
    }

    async fn write(&self, torrent: i64, date: i64, rank: i64, is_film: bool) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             VALUES ($1, 'torrent', 1, false, now(), now())",
        )
        .bind(hash(torrent))
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO torrent_contents \
             (info_hash, content_type, languages, size, tsv, published_at, created_at, updated_at) \
             VALUES ($1, $2, '[]', 1, $3::text::tsvector, to_timestamp($4), now(), now())",
        )
        .bind(hash(torrent))
        .bind(if is_film { "movie" } else { "music" })
        // PostgreSQL ranks a word by its weight, and A is the greatest.
        .bind(format!("{WORD}:1{}", if rank == 1 { "A" } else { "" }))
        .bind(BEGIN + date * DAY)
        .execute(&mut *tx)
        .await?;
        Ok(tx.commit().await?)
    }

    /// Whether there was one. Its other row goes with it.
    async fn remove(&self, torrent: i64) -> Result<bool> {
        let done = sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
            .bind(hash(torrent))
            .execute(&self.pool)
            .await?;
        Ok(done.rows_affected() == 1)
    }

    /// The date, the rank, and whether it is a film, by torrent.
    async fn rows(&self) -> Result<BTreeMap<i64, (i64, i64, bool)>> {
        let rows: Vec<(i64, i64, i64, bool)> = sqlx::query_as(
            "SELECT get_byte(info_hash, 0)::bigint - 16, \
                    (extract(epoch FROM published_at)::bigint - $1) / $2, \
                    (ts_rank_cd(tsv, $3::text::tsquery) > 0.5)::int::bigint, \
                    content_type = 'movie' \
             FROM torrent_contents WHERE tsv @@ $3::text::tsquery",
        )
        .bind(BEGIN)
        .bind(DAY)
        .bind(WORD)
        .fetch_all(&self.pool)
        .await?;
        let count = rows.len();
        let rows: BTreeMap<_, _> = (rows.into_iter())
            .map(|(torrent, date, rank, is_film)| (torrent, (date, rank, is_film)))
            .collect();
        ensure!(rows.len() == count, "two rows for one torrent");
        Ok(rows)
    }
}

impl Run for Drive<'_> {
    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>> {
        let number = |at: usize| args[at].as_i64().with_context(|| format!("args {args}"));
        let flag = |at: usize| args[at].as_bool().with_context(|| format!("args {args}"));
        Ok(Some(match action {
            "ask" => {
                let page = number(0)?;
                let can = !self.answers.contains_key(&page);
                if can {
                    self.ask(page).await?;
                }
                can
            }
            "search" => {
                let films_only = flag(0)?;
                let can = self.films_only != films_only;
                if can {
                    self.films_only = films_only;
                    self.forget_the_answers();
                }
                can
            }
            "save" => {
                let row = (number(1)?, number(2)?, flag(3)?);
                let torrent = number(0)?;
                let can = self.rows().await?.get(&torrent) != Some(&row);
                if can {
                    self.remove(torrent).await?;
                    self.write(torrent, row.0, row.1, row.2).await?;
                    self.forget_the_answers();
                }
                can
            }
            "delete" => {
                let can = self.remove(number(0)?).await?;
                if can {
                    self.forget_the_answers();
                }
                can
            }
            _ => return Ok(None),
        }))
    }

    async fn state(&mut self) -> Result<Value> {
        let rows: Vec<Value> = (self.rows().await?.into_iter())
            .map(|(torrent, (date, rank, is_film))| {
                json!([torrent, { "date": date, "rank": rank, "is_film": is_film }])
            })
            .collect();
        Ok(json!({
            "rows": rows,
            "films_only": self.films_only,
            "answers": Vec::from_iter(&self.answers),
            "counted": self.counted,
        }))
    }

    async fn end(self) -> Result<()> {
        Ok(())
    }
}
