//! When the loader has to see one more source to decide whether to split the job.

use super::*;

async fn load(run: &str, hashes: &[&str], sources: i32) -> Result<Seen, Refusal> {
    let pool = connect().await;
    remove_fault(&pool).await;
    seed_tmdb_fixture(&pool).await;
    // Each torrent starts with one source. The limit is per torrent, not per job.
    seed_extra_sources(&pool, HASH_LOCAL, sources - 1).await;
    let actual: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM torrents_torrent_sources WHERE info_hash = decode($1, 'hex')",
    )
    .bind(HASH_LOCAL)
    .fetch_one(&pool)
    .await
    .expect("count the sources");
    assert_eq!(actual, i64::from(sources));
    let over = sources > 1_024;
    let local = if over {
        torrent(HASH_LOCAL, "TooBig", None)
    } else {
        torrent(HASH_LOCAL, "Good", Some("movie/tmdb/42"))
    };
    let mut stage = Stage::set(
        run,
        pool,
        vec![local, torrent(HASH_FOUND, "Good", Some("movie/tmdb/777"))],
        found_answers(),
    )
    .await;
    let parent = stage.enqueue(hashes).await;
    let (capture, logs) = capture_logs();
    let (outcome, look) = stage.poll().await;
    drop(logs);
    let children: &[&str] = if over { &[HASH_LOCAL, HASH_FOUND] } else { &[] };
    let status = after_stop(&stage.recorder, &parent, hashes, children).await;
    let played = stage.play_out().await;

    let split = matches!(&outcome, Ok(AdmittedConsumeOutcome::Split { job, children: 2 }) if job.id == parent);
    let processed = matches!(&outcome, Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })) if job.id == parent);
    if split != over || processed == over {
        return Err(Refusal::new(
            "the parent must split only above the source limit",
            format!("{sources} sources, processed={processed}, split={split}"),
        ));
    }
    let right = if over {
        // Two child inserts could also come from a carve. Check the loader's
        // actual refusal and the entire commit, including the parent.
        let mut wanted = children.iter().copied().map(child_row).collect::<Vec<_>>();
        wanted.sort_by_key(|row| row["fingerprint"].to_string());
        capture.text().contains(&format!(
            "torrent {HASH_LOCAL} has 1025 source rows, above the 1024-row limit"
        )) && matches!(look.commits.as_slice(), [commit]
            if commit.author == WORKER && commit.writes.len() == 3 && added_jobs(commit) == wanted)
    } else {
        matches!(look.commits.as_slice(), [_, settle]
            if settle.author == WORKER && settle.writes.len() == 1)
    };
    if status? != "processed" || look.undone != Some(0) || !right {
        return Err(Refusal::new(
            "the parent must commit with its children",
            format!("{look:?}"),
        ));
    }
    let verdict = COMMITS.read(&played.recording);
    if !matches!(verdict, Verdict::Conforms(_)) {
        return Err(Refusal::from_message(verdict));
    }
    let end = played
        .recording
        .end
        .expect("the model checked the final read");
    let (persisted, failed) = if over {
        (json!(["found"]), json!(["local"]))
    } else {
        (json!(["found", "local"]), json!([]))
    };
    if played.jobs.len() != 1 + children.len()
        || end["active"] != json!([])
        || end["persisted"] != persisted
        || end["failed"] != failed
        || end["misfiled"] != json!([])
        || end["deleted"] != json!([])
    {
        return Err(Refusal::new(
            "the worker must file every admitted torrent",
            end,
        ));
    }
    let mut seen = Seen::nothing();
    seen.mark(sources == 1_023, "one source below the limit");
    seen.mark(sources == 1_024, "the full allowance in one job");
    seen.mark(over, "one extra source splits the job");
    seen.mark(hashes.len() > 2, "a repeated hash counts once");
    Ok(seen)
}

#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
fn a_split_needs_one_source_too_many() {
    let config = Config::default()
        .name("source_limit")
        .seed(20_261_227)
        .tests(24)
        .timeout(Duration::from_secs(180))
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let sources = |g: &mut Source| *g.pick(&[1_023, 1_024, 1_025]);
    let hashes = gens::vec(gens::pick_from(vec![HASH_LOCAL, HASH_FOUND]))
        .len(2..=4)
        .filter("both torrents", |hashes| {
            hashes.contains(&HASH_LOCAL) && hashes.contains(&HASH_FOUND)
        });
    let mut run = 0;
    let report = bitmagnet_campaign::run(&config, (sources, hashes), |(count, hashes)| {
        run += 1;
        runtime.block_on(load(&format!("source_limit/{run:05}"), &hashes, count))
    });
    let wanted = [
        "a repeated hash counts once",
        "one extra source splits the job",
        "one source below the limit",
        "the full allowance in one job",
    ];
    assert_seen(&report, wanted.map(|label| (label, 1)));
}
