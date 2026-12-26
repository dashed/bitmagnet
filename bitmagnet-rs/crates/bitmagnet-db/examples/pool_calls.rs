//! Ways to ask PostgreSQL through a pool, for `checks/pool_calls.py`. Nothing runs them.
//!
//! What is called `past_…` waits as long as PostgreSQL is silent. The check has to find the calls that
//! stand above it, and nothing else in this file.

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::{BoundedTransaction, Reader};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use sqlx::{
    Acquire, ConnectOptions, Connection, Executor, PgConnection, PgExecutor, PgPool, Postgres,
};
use tokio::time::Instant;

type Failure = Box<dyn Error>;
type AnotherName = PgPool;

const SQL: &str = "SELECT 1";

struct Store {
    of_the_store: Arc<PgPool>,
}

impl Store {
    // finds: fetch_one
    async fn past_a_field(&self) -> Result<(), Failure> {
        sqlx::query(SQL).fetch_one(&*self.of_the_store).await?;
        Ok(())
    }

    // finds: begin
    async fn past_a_transaction(&self) -> Result<(), Failure> {
        let mut transaction = self.of_the_store.begin().await?;
        fine_with_a_connection(&mut transaction).await?;
        Ok(transaction.commit().await?)
    }

    // finds: acquire
    async fn past_a_connection(&self) -> Result<(), Failure> {
        fine_with_a_connection(&mut *self.of_the_store.acquire().await?).await
    }

    async fn fine_with_a_limit(&self) -> Result<(), Failure> {
        let until = Instant::now() + Duration::from_secs(1);
        Reader::until(self.of_the_store.as_ref(), until)
            .fetch_one(sqlx::query(SQL))
            .await?;
        BoundedTransaction::begin(self.of_the_store.as_ref(), until)
            .await?
            .fetch_all(sqlx::query(SQL))
            .await?
            .commit()
            .await?;
        Ok(())
    }
}

// finds: fetch_one
async fn past_an_alias(db: &AnotherName) -> Result<(i32,), Failure> {
    Ok(sqlx::query_as(SQL).fetch_one(db).await?)
}

// finds: fetch_one
async fn past_a_value(db: PgPool) -> Result<i32, Failure> {
    let ask = async || sqlx::query_scalar(SQL).fetch_one(&db).await;
    Ok(ask().await?)
}

// finds: execute
async fn past_a_choice(db: &PgPool) -> Result<(), Failure> {
    tokio::select! {
        done = sqlx::query(SQL).execute(db) => { done?; }
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    Ok(())
}

// finds: fine_with_any_executor, fine_with_an_impl
async fn past_a_function(db: &PgPool) -> Result<(), Failure> {
    fine_with_any_executor(db).await?;
    fine_with_an_impl(db).await
}

// finds: execute, begin
async fn past_a_trait(db: &PgPool) -> Result<(), Failure> {
    db.execute(SQL).await?;
    Ok(Acquire::begin(db).await?.commit().await?)
}

// finds: fetch
fn past_a_stream(db: &PgPool) {
    drop(sqlx::query(SQL).fetch(db));
}

async fn fine_with_any_executor<'db, E>(db: E) -> Result<(), Failure>
where
    E: Executor<'db, Database = Postgres>,
{
    sqlx::query(SQL).execute(db).await?;
    Ok(())
}

async fn fine_with_an_impl(db: impl PgExecutor<'_>) -> Result<(), Failure> {
    sqlx::query(SQL).execute(db).await?;
    Ok(())
}

async fn fine_with_a_connection(connection: &mut PgConnection) -> Result<(), Failure> {
    sqlx::query(SQL).execute(&mut *connection).await?;
    Ok(())
}

// finds: PgConnection::connect, PgConnection::connect_with, PgConnectOptions::connect
async fn past_the_pool(options: &PgConnectOptions) -> Result<(), Failure> {
    PgConnection::connect("postgres://localhost")
        .await?
        .close()
        .await?;
    PgConnection::connect_with(options).await?.close().await?;
    Ok(options.connect().await?.close().await?)
}

// finds: PgListener::connect, PgListener::connect_with
async fn past_with_a_listener(db: &PgPool) -> Result<(), Failure> {
    PgListener::connect("postgres://localhost")
        .await?
        .unlisten_all()
        .await?;
    Ok(PgListener::connect_with(db).await?.unlisten_all().await?)
}

/// A pool has a limit for this, `acquire_timeout`.
async fn fine_to_make_a_pool(options: PgConnectOptions) -> Result<PgPool, Failure> {
    Ok(PgPoolOptions::new().connect_with(options).await?)
}

/// Hands the pool on, and asks nothing.
fn fine_to_hand_on(store: Option<&Store>) -> Option<PgPool> {
    let db = store.map(|store| store.of_the_store.as_ref())?;
    println!("{db:?} has {} connections", db.size());
    (!db.is_closed()).then(|| db.clone())
}

async fn all(of_the_store: Arc<PgPool>) -> Result<(), Failure> {
    let store = Store { of_the_store };
    let db = &fine_to_hand_on(Some(&store)).ok_or("closed")?;
    store.past_a_field().await?;
    store.past_a_transaction().await?;
    store.past_a_connection().await?;
    store.fine_with_a_limit().await?;
    past_an_alias(db).await?;
    past_a_value(db.clone()).await?;
    past_a_choice(db).await?;
    past_a_function(db).await?;
    past_a_trait(db).await?;
    past_a_stream(db);
    past_the_pool(&db.connect_options()).await?;
    past_with_a_listener(db).await?;
    fine_to_make_a_pool(PgConnectOptions::new()).await?;
    Ok(())
}

fn main() {
    let _ = all;
    println!("This is for checks/pool_calls.py to read.");
}
