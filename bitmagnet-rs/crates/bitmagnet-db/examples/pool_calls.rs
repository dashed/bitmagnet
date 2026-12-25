//! Ways to ask PostgreSQL through a pool, for `checks/pool_calls.py`. Nothing runs them.
//!
//! What is called `past_…` waits as long as PostgreSQL is silent, and the check has to find it. The
//! others are fine.

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_db::{BoundedTransaction, Reader};
use sqlx::{Acquire, Executor, PgConnection, PgExecutor, PgPool, Postgres};
use tokio::time::Instant;

type Failure = Box<dyn Error>;
type AnotherName = PgPool;

const SQL: &str = "SELECT 1";

struct Store {
    of_the_store: Arc<PgPool>,
}

impl Store {
    async fn past_a_field(&self) -> Result<(), Failure> {
        sqlx::query(SQL).fetch_one(&*self.of_the_store).await?;
        Ok(())
    }

    async fn past_a_transaction(&self) -> Result<(), Failure> {
        let mut transaction = self.of_the_store.begin().await?;
        fine_with_a_connection(&mut transaction).await?;
        Ok(transaction.commit().await?)
    }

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

async fn past_an_alias(db: &AnotherName) -> Result<(i32,), Failure> {
    Ok(sqlx::query_as(SQL).fetch_one(db).await?)
}

async fn past_a_value(db: PgPool) -> Result<i32, Failure> {
    let ask = async || sqlx::query_scalar(SQL).fetch_one(&db).await;
    Ok(ask().await?)
}

async fn past_a_choice(db: &PgPool) -> Result<(), Failure> {
    tokio::select! {
        done = sqlx::query(SQL).execute(db) => { done?; }
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    Ok(())
}

async fn past_a_function(db: &PgPool) -> Result<(), Failure> {
    fine_with_any_executor(db).await?;
    fine_with_an_impl(db).await
}

async fn past_a_trait(db: &PgPool) -> Result<(), Failure> {
    db.execute(SQL).await?;
    Ok(Acquire::begin(db).await?.commit().await?)
}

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

/// Hands the pool on, and asks nothing.
fn fine_to_keep(db: Option<&PgPool>) -> Option<Store> {
    let db = db.filter(|db| !db.is_closed()).map(PgPool::clone)?;
    println!("{db:?} has {} connections", db.size());
    Some(Store {
        of_the_store: Arc::new(db),
    })
}

async fn all(db: &PgPool) -> Result<(), Failure> {
    let store = fine_to_keep(Some(db)).ok_or("closed")?;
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
    Ok(())
}

fn main() {
    let _ = all;
    println!("This is for checks/pool_calls.py to read.");
}
