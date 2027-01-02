//! What becomes of the torrents that the crawler saves, on PostgreSQL.
//!
//! The crawler's part is the real [`DhtPersistTorrentWorker`] with its real
//! writer, and the jobs are claimed and settled by the real [`QueueStore`]. `sources`
//! has the other worker of the crawler that saves. Each
//! test works in a copy of the database that `BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL`
//! names, and reads what is left over connections of its own.
//!
//! [`DhtPersistTorrentWorker`]: bitmagnet_dht_crawler::DhtPersistTorrentWorker
//! [`QueueStore`]: bitmagnet_queue::QueueStore

mod blob_durability;
mod blocked;
mod canonical;
mod cases;
#[path = "../../../bitmagnet-processor/tests/worker_pg/commit_proxy.rs"]
#[allow(dead_code)] // Its other user needs more of it.
mod commit_proxy;
#[path = "../../../bitmagnet-queue/tests/consume/mod.rs"]
mod consume;
mod crawler;
mod database;
mod drive;
mod histories;
mod imports;
#[path = "../../../bitmagnet-db/tests/support/mod.rs"]
mod proxy;
mod rights;
mod rows;
mod sources;
mod sparse_identity;
mod two_names;
mod worker;
