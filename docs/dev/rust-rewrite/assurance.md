<!-- Written by spec/assurance.py from spec/assurance.toml. Change that file. -->

# How well each guarantee is established

A level belongs to one guarantee, not to a program. CI fails if a level here has no check in [`campaigns.txt`](spec/campaigns.txt) that establishes it, if that check is about something else, if nothing shows that it can fail, or if there is a way around an owner that this page does not name.

| Level | Means | Established by |
| --- | --- | --- |
| L1 | Formal specification | a model that states the rule |
| L2 | Model verified | Spock, Everystate, or a theorem about a definition. It says nothing about the code, also where the line is `inductive`: a proof for every size of the model |
| L3 | Implementation conforms | the real code, driven by Spock, recorded and judged, or run on generated input. It holds for the runs that were tried |
| L4 | Correct by construction | types, and one place in the code that can do it |
| L5 | Implementation proven | a proof about the real Rust code, by Lean or Kani |
| L6 | Refinement proven | a proof that the real code refines the specification |

Go's behaviour is no specification of a guarantee. Only the parsers and the classifier take it as one. A comparison with recorded answers of Go is worth having, and gives no level here.

**For the crawler, level 5 is for what it decides.** The network, how Tokio schedules its tasks, and what PostgreSQL does stay at level 3: they are checked by running the real code, and no proof covers them. So a guarantee at level 5 also names what it leaves to them.

CI can't tell whether a theorem or a model says what the promise means. So each proof that counts for L5 or L6 has a sentence here, for a reader to compare.

**A check counts only as long as it notices planted bugs.** The bugs for the proofs are planted again when the code or the proofs change. Each list in [`planted`](spec/planted) runs in its turn on the main line, about once a week, and [these runs](https://github.com/dashed/bitmagnet/actions/workflows/planted-nightly.yml) are red if one has had no good run in 14 days.

## Overview

| Part | Guarantee | Now | Target | Priority |
| --- | --- | --- | --- | --- |
| DHT messages | [Every packet from the network becomes a message that keeps the rules, or an error](#dht-decoder) | L5 | L5 | P0 |
| DHT messages | [Addresses, nodes and IDs are read from and written to exactly the bytes that BEP 5 and BEP 32 name](#compact-values) | L5 | L5 | P0 |
| DHT messages | [No packet ends the loop that takes every datagram, and a reply that cannot be sent costs no other peer its answer. A socket that is gone ends the loop](#dht-loop) | L1, L2, L3, L5 | L5 | P1 |
| DHT messages | [The routing tree is exactly the set of IDs that were admitted and not dropped, each with its own value, and its counts are true](#dht-routing-tree) | L1, L5 | L5 | P0 |
| DHT messages | [After every change, what the map by address names is there, and a hash has at most 50 peers, the ones that were named last](#dht-table) | L1, L2, L3, L4, L5 | L5 | P1 |
| DHT messages | [Each query ends exactly once: with the answer of the node that was asked, with its error, or with the timeout](#dht-transactions) | L1, L2, L3, L5 | L5 | P1 |
| DHT messages | [Queries and connections of our own go only to addresses that somebody on the public network can have. Whoever asks us gets a reply, wherever the query came from](#dht-addresses) | L1, L2, L3, L4, L5 | L5 | P1 |
| DHT messages | [Each address and the inbound total have a burst and a refill rate. A refusal takes no token. A cancelled wait returns its reservation only if there is no later one. Only full buckets may be dropped](#dht-limits) | L1, L2, L3, L5 | L5 | P2 |
| DHT messages | [Each maintenance lane asks at most one question per canonical IP address at a time, dispatches only to the canonical IP covered by its lane permit from a single address snapshot, holds a permit across queued/waiting/in-flight states, releases permits on completion/cancellation/stop, skips gone retained nodes, and excludes occupied addresses from KTable producer selection](#dht-one-question) | L1, L2, L3, L4 | L4 | P1 |
| DHT messages | [Requests that wait for a busy address leave the places of the workers to the others](#dht-busy-address) | L1, L2, L3 | L3 | P2 |
| DHT crawler | [Each hash gets through the stages, or leaves for a reason that is counted](#crawler-stages) | L1, L2, L3, L4, L5 | L5 | P0 |
| DHT crawler | [A get-peers or scrape plan offers the returned nodes in order and has one final outcome for the requested hash](#node-answers) | L1, L5 | L5 | P1 |
| DHT crawler | [The stage decision keeps a successful result, gives up a stopped question and distinguishes a busy address from an unanswered request and an empty get-peers answer](#node-question-end) | L5 | L5 | P1 |
| DHT crawler | [For one answer, a successful offer counts one node and keeps just the rest. A deadline, closure or interruption accounts for all nodes still waiting, including the one being offered](#returned-nodes) | L5 | L5 | P1 |
| DHT crawler | [The stages never wait for each other in a circle, and a node on its way back waits for a second at most](#crawler-queues) | L1, L2, L3, L4, L5 | L5 | P1 |
| DHT crawler | [Discovered nodes from `get_peers`, `scrape`, and `sample_infohashes` replies never block worker slots, stay within a bounded concurrency limit, account for every offered node once, and drain on shutdown](#node-handover) | L1, L2, L3 | L3 | P1 |
| DHT crawler | [Triage probes an in-memory blocked-torrents Bloom snapshot strictly within its capture-time TTL with zero database queries, discards and fails closed on slow reads that arrive already past TTL, preserves every locally committed block across concurrent stale refreshes and cap-overflow evictions, never pollutes the cache on failed writes, and fails closed on refresh errors](#cached-block-filter) | L1, L2, L3 | L3 | P1 |
| DHT crawler | [Whatever budget and stages it is given, the split stays within the budget, each stage has at least one place and none more than its rate limit, and no other such split is faster](#stage-split) | L1, L5 | L5 | P2 |
| DHT crawler | [If a budget is set, the crawler's three stages have the places that the split gives them, for the measured proportions 2,784 : 236 : 1,569](#stage-places) | L3 | L3 | P2 |
| DHT crawler | [For one admitted hash, ask peers for missing torrent or file data, scrape missing or stale counts and keep complete current data. Counts at the cutoff are current](#triage-row) | L5 | L5 | P1 |
| DHT crawler | [Keep the first source for each identity, reject a foreign filter result as a whole and match the last row to each distinct permitted identity](#triage-batch) | L5 | L5 | P1 |
| DHT crawler | [A hash rests only after a lookup that did not get its torrent, never for longer than six hours, and changes nothing for another hash, unless that one has to make room](#hash-rests) | L1, L2, L5 | L5 | P2 |
| DHT crawler | [If failed hashes are set to rest, each end of a lookup is remembered for the hash that it was about, and a hash of a sample goes on only if it doesn't rest](#hash-rests-in-the-crawler) | L1, L2, L3, L4 | L4 | P2 |
| DHT crawler | [The books of a stage count each hash and each result once, and what each of its places does](#stage-books) | L1, L2, L3, L4, L5 | L5 | P0 |
| DHT crawler | [The loop of a stage ends once nobody can send any more or its time is up, if every batch at work ends or is dropped. It hears of all that can happen meanwhile, and at the end it holds nothing](#stage-loop) | L1, L2, L3, L5 | L5 | P0 |
| DHT crawler | [A stop ends the crawler in time, from outside or inside, also with a silent database, and says what it cut off](#crawler-stop) | L1, L2, L3, L4, L5 | L5 | P1 |
| DHT crawler | [One reply gives no more than 200 peers, and a sample no more than 20 new hashes, both chosen at random. A query waits for its turn no longer than 20 seconds, and a node that was not asked stays in the table. The peers of one hash have five minutes together. A node is only asked for hashes if it is due, and chance decides which 60 of them are next](#crawler-limits) | L3, L4 | L4 | P1 |
| DHT crawler | [The crawler reports success to the frame exactly when it returned a clean external stop and its shutdown summary records no dropped items or abandoned writes](#crawler-exit) | L5 | L5 | P0 |
| DHT crawler | [The crawler is ready only while all its parts run. What ends it first starts the one clock of its stop, nothing is closed while a part may need it, and whatever still runs has been told to end. It says that the end was clean only if somebody asked for it and everything ended well](#crawler-order) | L1, L2, L3, L5 | L5 | P0 |
| DHT crawler | [A stop from outside is a good end for the crawler's maintenance, in whatever order its tasks hear it. A task that had ended by itself, failed or panicked is reported](#maintenance-end) | L1, L2, L3, L5 | L5 | P2 |
| DHT crawler | [A program hears every signal, closes what it opened in order, ends within its limit whatever its work or a client does, and says that all went well only if that is true. A stop leaves each request the time that it may take](#program-end) | L1, L2, L3, L5 | L5 | P1 |
| DHT crawler | [A stop takes no longer than its limit, the work has its share of it, and a pod is asked for a grace period that is enough](#stop-times) | L5 | L5 | P1 |
| DHT crawler | [Keep the exact prefix still in doubt between tries. For each completed part, count its outcome once and give both stages its reason, keeping the last error category. The stage must charge each answer to its own reason even when the batch stops just after it leaves. For two distinct keys with the second confirmed, release the eligible scrapes in order and keep the rest with their suppliers.](#save-in-doubt) | L5 | L5 | P0 |
| DHT crawler | [A torrent is saved together with a job that will read it, or not at all, and one that can't be saved costs no other](#crawler-save) | L1, L2, L3, L4, L5 | L5 | P0 |
| DHT crawler | [The crawler saves the files, summary, pieces and source under the chosen name of each hybrid torrent and leaves jobs that read those versions](#crawler-hybrid-rows) | L3 | L3 | P0 |
| DHT crawler | [A scrape updates each existing torrent with its own first counts in the batch, once, and adds no classifier job](#crawler-source-counts) | L3 | L3 | P0 |
| DHT crawler | [For each name in a batch the name table selects the first observation, including its payload, exactly once](#crawler-source-plan) | L5 | L5 | P0 |
| DHT crawler | [Of the finds of a batch, those are saved whose metadata is right and whose torrent is not saved under another name, each torrent once, and none is lost without a reason](#crawler-finds) | L1, L5 | L5 | P1 |
| DHT crawler | [Metadata from a peer is put together completely and in order, or not at all, and it is compared with the hash that this peer was asked for](#metadata-exchange) | L2, L3, L4, L5 | L5 | P1 |
| DHT crawler | [A torrent is handed to the save exactly if its metadata has the hash that was asked for, can be saved and is wanted. Its hash is blocked only if it could be saved and isn't wanted. Each peer is asked at most once and in order, and one that was busy gets one more turn after all others, until one has the metadata or the time is up](#metadata-rules) | L1, L2, L3, L4, L5 | L5 | P1 |
| DHT crawler | [A torrent with two info hashes is saved once, is not asked for again, and does not come back under one hash after it was blocked under the other](#torrent-two-names) | L1, L2, L3 | L3 | P1 |
| DHT crawler | [A torrent that somebody deletes and blocks while a crawler saves it doesn't come back, and costs the others of its batch nothing](#deleted-while-saved) | L1, L2, L3 | L4 | P1 |
| DHT crawler | [Metadata is taken only if it has the hash that was asked for](#crawler-metadata) | L4, L5 | L5 | P1 |
| DHT crawler | [What all peers together have sent stays within one limit of memory until it is saved, and the requests never all wait for each other](#peer-memory) | L1, L2, L3, L5 | L5 | P1 |
| DHT crawler | [The ID of a node is never taken for the hash of a torrent, nor the other way round](#identities) | L4 | L4 | P2 |
| Queue | [Each job settles once, whoever fails, disconnects or dies, with Go beside it, through the handoff and back. A job past its deadline fails for good](#queue-one-owner) | L1, L2, L3, L4 | L4 | P1 |
| Queue | [At commit, each payload requested by `ensure_process_torrent_jobs` has a waiting job. A worker that processes it reads after the commit](#queue-covers-change) | L1, L2, L3, L5 | L5 | P0 |
| Queue | [Every program that changes a torrent calls `ensure_process_torrent_jobs` in the same transaction](#every-change-asks) | L3 | L4 | P0 |
| Queue | [Splitting, a retry, a crash or a lost reply never loses a torrent of a job](#worker-keeps-torrents) | L1, L2, L3, L5 | L5 | P1 |
| Queue | [Each torrent of a job is saved, deleted, gone or in exactly one job that follows, or the job itself stays in the queue or has failed. Splitting a job ends](#job-plan) | L4, L5, L6 | L6 | P0 |
| Queue | [A worker outlives errors of the database, waits before it polls again, takes nothing after a stop, and stops in time](#worker-loop) | L1, L2, L3, L4 | L4 | P1 |
| Queue | [A job that PostgreSQL doesn't let the `process_torrent` worker settle holds up no other, and is done once the cause is repaired](#refused-settles) | L1, L2, L3 | L3 | P1 |
| Queue | [A batch plans each torrent that it selects exactly once, and ends](#batch-plan) | L1, L3, L5 | L5 | P1 |
| Queue | [After a batch is requested, a job reads every torrent that it selects, also if equal jobs wait or run](#batch-jobs) | L1, L2, L3 | L3 | P1 |
| Queue | [Each queue worker does its work with the rights that are listed for it, and no others](#worker-rights) | L3 | L3 | P1 |
| Crawler | [The crawler starts only with all rights that it needs in the database, and needs none that isn't listed](#crawler-rights) | L3 | L3 | P1 |
| Queue | [The cleanup deletes a finished job once its time is up and never another one, and somebody does it in every step of the switch from Go to Rust and back](#queue-cleanup) | L1, L2, L3 | L3 | P1 |
| Queue | [A sweep of the cleanup is said to have got through only if it did, the next batch follows without a pause only after one that deleted something, and an error is reported as what it was](#cleanup-sweep) | L5 | L5 | P1 |
| Queue | [The wait before a retry stays within its limits for every number of retries](#backoff) | L5 | L5 | P2 |
| Queue | [A job whose process has died pauses before it runs again, so the others get their turn. No try is counted for it](#lost-claims) | L1, L2, L3 | L3 | P0 |
| Queue | [The sole live process_torrent worker can claim jobs of every priority. Beside Go the organic claim respects the configured bound. Only a live classifier can take work that needs TMDB or search](#claimed-priorities) | L1, L2, L3, L5 | L5 | P0 |
| Queue | [A claimed job runs unless it is late, can't be counted, or its last claim was lost. What its handler says decides how it ends, and each new try leaves one less](#job-settlement) | L5 | L5 | P0 |
| Classification and deletion | [A commit whose reply is lost counts as unknown, never as done or as rolled back](#commit-outcome) | L1, L2, L3, L4 | L4 | P0 |
| Classification and deletion | [Transactions that are written with `Write` never wait for each other in a circle](#lock-order) | L1, L2, L3, L5, L6 | L6 | P1 |
| Classification and deletion | [A torrent that the classifier deletes goes away, and no other, nor one that changed since it was read](#deletions) | L1, L2, L3, L4 | L4 | P1 |
| Classification and deletion | [Only unchanged torrents with the required locks are accepted. Each retry considers fewer hashes and each distinct hash gets one answer.](#version-decision) | L5 | L5 | P1 |
| Classification and deletion | [A result is saved only for the version of the torrent that it was made from, and one row is left](#fresh-classification) | L1, L2, L3 | L3 | P1 |
| Classification and deletion | [What a user is told of a deletion, a tag, a reprocess or a purge is true, a refused request changed nothing, and only an import brings a deleted torrent back](#user-changes) | L1, L2, L3 | L4 | P1 |
| Classification and deletion | [The hash of a deleted torrent is in the filter once the deletion is reported, whoever else writes it and whatever is killed](#blocked-stays-blocked) | L1, L2, L3 | L4 | P1 |
| Classification and deletion | [A write to a cell of the filter changes no other cell, a cell never goes below zero, and right after an entry is added it is found](#filter-cells) | L5 | L5 | P0 |
| Classification and deletion | [The parsers and the classifier answer as Go's do](#parsers) | L3 | L3 | P2 |
| Search and storage | [A search index has every change up to its watermark, also after a power cut or once old deletions are pruned, and catches up with a backlog of any size](#index-follows) | L1, L2, L3, L5 | L5 | P2 |
| Search and storage | [A follower whose rounds fail always pauses, and never longer than five minutes, whatever its interval and however often it fails](#follower-wait) | L5 | L5 | P2 |
| Search and storage | [What the manifest names is complete and on disk, whenever the power fails](#parquet-publish) | L1, L2, L3, L4 | L4 | P1 |
| Search and storage | [Folding layers of the file search never changes an answer, and a deleted torrent never comes back](#parquet-layers) | L1, L2, L3 | L3 | P1 |
| Search and storage | [Each search for torrents or files gets one answer in time, an error is never an empty page, and a path index that recovered is asked again](#search-answers) | L1, L2, L3, L5 | L5 | P2 |
| Search and storage | [Each API request for a torrent, its files or tag suggestions reads one database snapshot, and a failure is never an empty answer](#torrent-reads) | L3 | L3 | P2 |
| Search and storage | [The list of the queue jobs has each job that was asked for once, in the order that was asked for, and counts those of every queue](#queue-job-list) | L3 | L3 | P2 |
| Search and storage | [How many jobs and torrents the API says there were in a minute, an hour or a day is what the database has](#counts-over-time) | L3 | L3 | P2 |
| Search and storage | [A search for files or paths shows what the indexes and the database have, each file once and in the order that was asked for, and says so if more files match than it can show](#file-search) | L3 | L3 | P2 |
| Search and storage | [A server says `up` only of what was up a short time ago, and answers in time, whatever PostgreSQL and the other servers do](#server-health) | L1, L2, L3 | L3 | P2 |
| Search and storage | [The pages of a torrent search neither skip nor repeat a torrent while nothing changes, and they are the same on both ways to them](#search-pages) | L3 | L3 | P2 |
| Search and storage | [A read with two statements gets the first answer that comes and leaves neither running, and slow reads don't take the connections from each other](#second-statement) | L1, L2, L3, L5 | L5 | P2 |
| Search and storage | [A connection on which PostgreSQL no longer answers soon loses its place in the pool, and whoever waits for one gets on or hears in time that there is none](#silent-connections) | L1, L2, L3 | L4 | P1 |
| Queue | [Whatever moment of a job PostgreSQL falls silent at, the poll ends, no connection is lost, the job is settled or free again, and the worker says that it is done only if it is](#silent-claims) | L1, L2, L3, L5 | L5 | P2 |
| Search and storage | [Equal torrents keep their order in the path index and in the main index when a torrent is written again or files are merged](#path-index-order) | L1, L2, L3, L5 | L5 | P2 |
| Search and storage | [Each Torznab page comes from one snapshot or ends in an error. For a fixed query and page size, consecutive pages neither skip nor repeat a matching row while the result set and its order stay the same](#torznab-pages) | L1, L2, L3 | L3 | P1 |
| Search and storage | [Whatever text is in the database, the feed is XML that a strict parser reads, and it reads back every character that XML can have](#torznab-readable) | L3, L4 | L4 | P2 |
| Search and storage | [How many files a torrent has is one answer for all: the number saved with it, else that of its summary, else the length of its list](#file-count) | L3 | L3 | P2 |
| Search and storage | [If a search for words has more hits than are ranked, all its pages come from the same newest ones, and a page behind them is an error and not the end](#newest-hits) | L1, L2, L3 | L3 | P1 |
| Importer | [The bytes of an import become the same lines wherever a piece of them ends, and no more than one line is held](#import-lines) | L1, L5 | L5 | P1 |
| Importer | [The books of an import count each line as what has become of it, and whoever goes on from the line that they name leaves out none that waits or is unknown](#import-books) | L1, L5 | L5 | P1 |
| Importer | [A line of an import becomes the torrent that Go makes of it, or is refused with a reason that names the field](#import-record) | L3 | L3 | P1 |
| Importer | [The importer counts confirmed saves, refusals and unknown outcomes separately. Its restart line skips no unfinished or unknown work](#import-saves) | L1, L2, L3 | L3 | P1 |
| Web app | [A page never shows an old answer as if it were the one to its question, and never waits forever](#webui-answers) | L1, L2, L3 | L3 | P2 |
| Every program | [A program takes all its settings at the start, or ends there and names one that is bad, without showing its value](#settings) | L1, L2, L3 | L3 | P2 |
| Storage optimization | [Same-file `(extension, [min_size, max_size])` existence summaries never emit a false definitive answer, never fall back unnecessarily on an admitted finite partition, never decide definitively on incomplete or stale evidence, and restore the exact full-list outcome on fallback](#storage-opt-file-filter) | L1, L3, L5 | L5 | P0 |
| Effects system | [Every effect executes only with granted capabilities, bounded concurrency/permits/dispatches, phase-fenced drain/stop transitions, revalidated retries, exact conservation accounting, and sound clean-exit verdicts](#effects-runtime) | L1, L2, L3, L4, L5, L6 | L6 | P0 |

## DHT messages

### dht-decoder

Every packet from the network becomes a message that keeps the rules, or an error.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/inbound.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`dht-decoder`](../../../bitmagnet-rs/.semguard/rules/dht-decoder.dl)
- **Ways around it:** none known
- **Now:** L5. Whole messages are proven safe for every datagram up to 65,507 bytes and every nesting depth up to 8 (oversized datagrams and trailing bytes fail closed): every decoder function advances within the input, respects the value and nesting limits, and never panics. Every primitive is proven for every input, including 1-to-20-digit signed 64-bit decimal integers (`0`, `-1`, `i64::MAX`, `i64::MIN`, and overflows) without standard-library stubs. For fixed keys and string lengths, and arbitrary string contents and arbitrary 64-bit integers (`port`, `interval`, `num`, `code`), it is proven that an odd entry in `values` costs no other one, that an `ip` without a port costs nothing, and that each of the five kinds of queries and seven kinds of answers decodes to what was on the wire. `ReceiveDispatcher` in `receive.rs` bounds the receive buffer to `MAX_INBOUND_DATAGRAM_BYTES`, rejects over-reported or zero-length datagrams, and passes slices directly to `KrpcMessage::decode_inbound`.
- **Evidence:** `harness bitmagnet_dht::inbound::proofs::*`, `harness bitmagnet_dht::inbound::message_proofs::*`, `harness bitmagnet_dht::inbound::answer_proofs::*`, `harness bitmagnet_dht::inbound::any_message_proofs::*`, `harness bitmagnet_dht::inbound::skip_proofs::*`
- **Proven:** Looking ahead returns the next byte or an unexpected-end error without advancing (`harness bitmagnet_dht::inbound::proofs::a_look_ahead_is_the_next_byte`); A container ends only at `e` and consumes it (`harness bitmagnet_dht::inbound::proofs::a_container_ends_at_its_e_and_nowhere_else`); A dictionary key is refused if no value precedes `e` or end of input (`harness bitmagnet_dht::inbound::proofs::a_key_needs_a_value_before_the_dictionary_ends`); Containers start with their token and respect the maximum nesting depth (`harness bitmagnet_dht::inbound::proofs::a_container_starts_with_its_letter_down_to_the_deepest_level`); Generic integer validation accepts exactly BEP 3 canonical decimal integers (`harness bitmagnet_dht::inbound::proofs::only_numbers_as_bep_3_writes_them_are_numbers`); Unsigned byte-string lengths match exact decimal arithmetic and fail closed on overflow (`harness bitmagnet_dht::inbound::proofs::a_length_is_the_number_that_its_digits_write_or_nothing`); Raw integer framing slices up to the first `e` and advances past it (`harness bitmagnet_dht::inbound::proofs::the_text_of_a_number_ends_at_the_first_e`); Positive 1..=20-digit decimal texts parse to exact `i64` values or fail closed on overflow (`harness bitmagnet_dht::inbound::proofs::a_positive_number_is_what_its_digits_write_or_nothing`); Negative 1..=20-digit decimal texts parse to exact `i64` values down to `i64::MIN` or fail closed (`harness bitmagnet_dht::inbound::proofs::a_negative_number_is_what_its_digits_write_or_nothing`); End-to-end `parse_integer` parses valid BEP 3 integers and rejects leading zeros or `-0` (`harness bitmagnet_dht::inbound::proofs::a_number_between_i_and_e_comes_out_as_it_is_written`); Byte strings return the exact payload bytes following their length prefix (`harness bitmagnet_dht::inbound::proofs::a_string_is_what_follows_its_length_or_an_error`); Raw byte strings return the exact payload bytes following their length prefix (`harness bitmagnet_dht::inbound::proofs::a_raw_string_is_what_follows_its_length_or_an_error`); Truncated byte strings fail closed without out-of-bounds indexing (`harness bitmagnet_dht::inbound::proofs::a_string_with_a_long_length_is_an_error_unless_it_is_there`); Truncated raw byte strings fail closed without out-of-bounds indexing (`harness bitmagnet_dht::inbound::proofs::a_raw_string_with_a_long_length_is_an_error_unless_it_is_there`); 20-byte strings decode to exact `Id20` values and all other lengths are refused (`harness bitmagnet_dht::inbound::proofs::a_string_of_20_bytes_is_read_as_an_id`); BEP 5 `ping` queries decode to their exact transaction ID and sender ID (`harness bitmagnet_dht::inbound::message_proofs::a_ping_comes_out`); BEP 5 `find_node` queries decode to their exact sender ID and target (`harness bitmagnet_dht::inbound::message_proofs::a_find_node_comes_out`); BEP 5 `get_peers` queries decode to their exact sender ID and info hash (`harness bitmagnet_dht::inbound::message_proofs::a_get_peers_comes_out`); BEP 51 `sample_infohashes` queries decode to their exact sender ID and target (`harness bitmagnet_dht::inbound::message_proofs::a_sample_infohashes_comes_out`); BEP 5 `announce_peer` queries decode for every 64-bit integer port and arbitrary token and hashes (`harness bitmagnet_dht::inbound::message_proofs::an_announce_peer_comes_out`); BEP 5 `announce_peer` queries with `implied_port` decode for every 64-bit integer port (`harness bitmagnet_dht::inbound::message_proofs::an_announce_peer_with_an_implied_port_comes_out`); Malformed `ip` fields without a port are ignored without failing the message (`harness bitmagnet_dht::inbound::message_proofs::an_ip_without_a_port_costs_nothing`); Malformed entries in `r.values` are skipped without dropping valid IPv4/IPv6 peers (`harness bitmagnet_dht::inbound::message_proofs::an_odd_entry_costs_no_other_address`); Mixed IPv4 and IPv6 addresses in `r.values` are decoded in wire order (`harness bitmagnet_dht::inbound::message_proofs::three_addresses_of_a_list_come_out_in_order`); BEP 5 responses with only `r.id` decode to their exact fields (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_only_an_id_comes_out`); BEP 5 IPv4 `r.nodes` responses decode every compact node exactly (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_nodes_comes_out`); BEP 32 IPv6 `r.nodes6` responses decode every compact node exactly (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_ipv6_nodes_comes_out`); BEP 5 `get_peers` responses decode their token and IPv4/IPv6 peer values (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_peers_comes_out`); BEP 51 `sample_infohashes` responses decode for every 64-bit `interval` and `num` and arbitrary samples (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_samples_comes_out`); BEP 5 error messages decode for every 64-bit error code and arbitrary message bytes (`harness bitmagnet_dht::inbound::answer_proofs::an_error_comes_out`); BEP 33 `BFsd` and `BFpe` scrape bloom filters decode without swapping or corrupting bytes (`harness bitmagnet_dht::inbound::answer_proofs::an_answer_with_both_scrape_filters_comes_out`); Skipping any unknown generic value advances within the input (`harness bitmagnet_dht::inbound::skip_proofs::a_skipped_value_ends_inside_the_input`); Skipping any unknown generic list advances within the input (`harness bitmagnet_dht::inbound::skip_proofs::a_skipped_list_ends_inside_the_input`); Skipping any unknown generic dictionary advances within the input (`harness bitmagnet_dht::inbound::skip_proofs::a_skipped_dictionary_ends_inside_the_input`); Skipping any unknown raw BEP-44/untyped value advances within the input (`harness bitmagnet_dht::inbound::skip_proofs::a_skipped_raw_value_ends_inside_the_input`); Skipping any unknown raw container advances within the input (`harness bitmagnet_dht::inbound::skip_proofs::a_skipped_raw_container_ends_inside_the_input`); Each digit step of signed integer accumulation matches exact 128-bit arithmetic without panic (`harness bitmagnet_dht::inbound::any_message_proofs::a_signed_number_grows_by_a_digit_or_is_none`); Every typed dictionary advances strictly within the message and enforces nesting depth (`harness bitmagnet_dht::inbound::any_message_proofs::a_dictionary_of_fields_stays_in_the_message`); Parsing `a.want` string lists of any form advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::a_list_of_strings_stays_in_the_message`); Parsing `r.values` peer address lists of any form advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::a_list_of_addresses_stays_in_the_message`); Parsing error lists of any form advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::an_error_of_any_form_stays_in_the_message`); Skipping generic values on any datagram length stays within the message and nesting limit (`harness bitmagnet_dht::inbound::any_message_proofs::any_skipped_value_stays_in_the_message`); Skipping generic lists on any datagram length stays within the message and nesting limit (`harness bitmagnet_dht::inbound::any_message_proofs::any_skipped_list_stays_in_the_message`); Skipping generic dictionaries on any datagram length stays within the message and nesting limit (`harness bitmagnet_dht::inbound::any_message_proofs::any_skipped_dictionary_stays_in_the_message`); Skipping raw values on any datagram length stays within the message and nesting limit (`harness bitmagnet_dht::inbound::any_message_proofs::any_skipped_raw_value_stays_in_the_message`); Skipping raw containers on any datagram length stays within the message and nesting limit (`harness bitmagnet_dht::inbound::any_message_proofs::any_skipped_raw_container_stays_in_the_message`); Parsing any argument field key advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::an_argument_of_any_form_stays_in_the_message`); Parsing an `a` dictionary of any form advances within the message and increases nesting depth (`harness bitmagnet_dht::inbound::any_message_proofs::arguments_of_any_form_stay_in_the_message`); Parsing any return field key advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::a_return_field_of_any_form_stays_in_the_message`); Parsing an `r` dictionary of any form advances within the message and increases nesting depth (`harness bitmagnet_dht::inbound::any_message_proofs::a_return_of_any_form_stays_in_the_message`); Parsing any top-level KRPC message field key advances within the message without panic (`harness bitmagnet_dht::inbound::any_message_proofs::a_message_field_of_any_form_stays_in_the_message`); Top-level `KrpcMessage::decode_inbound` refuses oversized datagrams, enforces trailing bytes, and never panics on any form up to 65,507 bytes (`harness bitmagnet_dht::inbound::any_message_proofs::a_message_of_any_form_stays_in_the_message`)
- **Refused:** 56 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Kani planted-bug controls in `kani_controls.py` cover primitives, signed 64-bit integer sign/overflow/`i64::MIN`, container nesting depth, datagram length limit, skipped values, queries, and answers.
- **Bounds:** Whole-message safety composes per-function contracts via Kani stubs (each recursive call is proven to advance the cursor and increase nesting depth; `the_entries_of_a_container_end_in_the_message` checks up to 5 entries as a whole and `an_entry_goes_on_or_the_container_ends` checks every step). Exact field-decoding proofs fix key order and string lengths while quantifying over all string bytes and all 64-bit integer values (replacing `parse_decimal_i64` with `any_parsed_i64`, while `parse_decimal_i64` itself is proven without stubs for all 1..=20-digit signed integers). Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5.
- **Architecture:** Done: one loop reads the entries of all containers, `parse_decimal_i64` accumulates unsigned magnitude without stdlib parsing, and `decode_inbound` is the only way in.
- **Way to L5:** Kani on the real decoder: for every packet up to a stated length it ends, stays inside its input and accepts only what keeps the rules. Contracts on the small functions for every length.
- **Done when:** The harnesses run in CI, each kind of message is shown to be reachable, and two planted bugs for each rule are refused.
- **Depends on:** [#218](https://github.com/dashed/bitmagnet/issues/218), [#38](https://github.com/dashed/bitmagnet/issues/38)

### compact-values

Addresses, nodes and IDs are read from and written to exactly the bytes that BEP 5 and BEP 32 name.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/compact.rs`
- **Programs:** `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`
- **Ways around it:** none known
- **Now:** L5. Proven for every single value, and a string of any other length is an error. In every list that fits in a datagram, each entry is read from its place. Lists of up to 8 entries and of 20 IDs are proven as a whole, read or written, and lists of 40 nodes with IPv4 as they are read. For every other length that fits in a datagram, each step of the loops is.
- **Evidence:** `harness bitmagnet_dht::compact::proofs::*`
- **Proven:** Each address and port of IPv4 is written as specified, and read back (`harness bitmagnet_dht::compact::proofs::an_ipv4_address_is_written_as_specified_and_read_back`); Each address and port of IPv6 is written as specified, and read back (`harness bitmagnet_dht::compact::proofs::an_ipv6_address_is_written_as_specified_and_read_back`); A string of any other length is no address, but an error (`harness bitmagnet_dht::compact::proofs::only_strings_of_6_or_18_bytes_are_addresses`); Each node with an address of IPv4 is written as specified, and read back (`harness bitmagnet_dht::compact::proofs::a_node_with_ipv4_is_written_as_specified_and_read_back`); Each node with an address of IPv6 is written as specified, and read back (`harness bitmagnet_dht::compact::proofs::a_node_with_ipv6_is_written_as_specified_and_read_back`); A string of any other length is no node, but an error (`harness bitmagnet_dht::compact::proofs::only_strings_of_26_or_38_bytes_are_nodes`); A string of any other length is no ID, but an error (`harness bitmagnet_dht::compact::proofs::only_strings_of_20_bytes_are_ids`); In each list that fits in a datagram, entry n with IPv4 is the bytes n widths from the start (`harness bitmagnet_dht::compact::proofs::each_ipv4_node_of_a_list_is_read_from_its_place`); In each list that fits in a datagram, entry n with IPv6 is the bytes n widths from the start (`harness bitmagnet_dht::compact::proofs::each_ipv6_node_of_a_list_is_read_from_its_place`); In each list that fits in a datagram, ID n is the bytes n widths from the start (`harness bitmagnet_dht::compact::proofs::each_id_of_a_list_is_read_from_its_place`); A list of up to 8 nodes with IPv4 is read as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ipv4_nodes_are_read_as_specified`); A list of up to 8 nodes with IPv6 is read as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ipv6_nodes_are_read_as_specified`); A list of up to 8 IDs is read as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ids_are_read_as_specified`); A list of up to 8 nodes with IPv4 is written as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ipv4_nodes_are_written_as_specified`); A list of up to 8 nodes with IPv6 is written as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ipv6_nodes_are_written_as_specified`); A list of up to 8 IDs is written as specified (`harness bitmagnet_dht::compact::proofs::up_to_8_ids_are_written_as_specified`); A list of 40 nodes with IPv4 is read as 40 nodes in their order, each as if it stood alone (`harness bitmagnet_dht::compact::proofs::forty_ipv4_nodes_are_read_one_by_one`); A list of 20 IDs is read as specified (`harness bitmagnet_dht::compact::proofs::twenty_ids_are_read_as_specified`); A list of 20 IDs is written as specified (`harness bitmagnet_dht::compact::proofs::twenty_ids_are_written_as_specified`); In each list that fits in a datagram, a step reads the next node with IPv4, puts it behind the others and leaves those as they are (`harness bitmagnet_dht::compact::proofs::the_next_ipv4_node_is_read_behind_the_others`); In each list that fits in a datagram, a step reads the next node with IPv6, puts it behind the others and leaves those as they are (`harness bitmagnet_dht::compact::proofs::the_next_ipv6_node_is_read_behind_the_others`); In each list that fits in a datagram, a step reads the next ID, puts it behind the others and leaves those as they are (`harness bitmagnet_dht::compact::proofs::the_next_id_is_read_behind_the_others`); In each list that fits in a datagram, a step writes the 26 bytes of a node with IPv4 behind the others as specified, and changes nothing before them (`harness bitmagnet_dht::compact::proofs::an_ipv4_node_is_written_behind_the_others`); In each list that fits in a datagram, the address of a node with IPv6 is written behind the others as specified, and nothing before it changes (`harness bitmagnet_dht::compact::proofs::an_ipv6_address_is_written_behind_the_others`); In each list that fits in a datagram, a step writes the 20 bytes of an ID behind the others as specified, and changes nothing before them (`harness bitmagnet_dht::compact::proofs::an_id_is_written_behind_the_others`); One entry with a byte too few or too many, or a single byte, is an error (`harness bitmagnet_dht::compact::proofs::a_list_with_a_part_of_an_entry_is_an_error`)
- **Refused:** 27 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** Any other list is proven one step at a time, among them the 40 nodes that this node writes. By hand is that right steps make a right list, and for longer lists that a node of IPv6 is its ID and then its address. The text of an ID is proven as an array of digits, and not as a `String`. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5.
- **Architecture:** Done: both kinds of lists are read through one function, and each loop takes one step that is a function of its own.
- **Way to L5:** Kani, for every value.
- **Done when:** The harnesses run in CI, and a wrong width, a wrong order, a lost entry and a byte too many are each refused, also behind the eighth entry.

### dht-loop

No packet ends the loop that takes every datagram, and a reply that cannot be sent costs no other peer its answer. A socket that is gone ends the loop.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_concurrent_supervisor.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/dht_concurrent_supervisor/step.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/failed_receive.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/dht_responder.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/dht_dispatch.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/reply.rs`
- **Programs:** `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`
- **Choke points:** Semguard's rule [`dht-loop`](../../../bitmagnet-rs/.semguard/rules/dht-loop.dl)
- **Ways around it:** A panic in a buggy task still ends the loop on purpose. `announce_token.rs` (MD5/hex/IP formatting), `krpc.rs` (wire encoding), and `KTable` locking remain outside Kani and are covered by unit/parity tests.
- **Now:** L1, L2, L3, L5. A failed reply has no way to the end of the loop: the one function that sends replies returns nothing. What ends the loop, how long it waits after a failed receive, who gets one of its places, how every inbound query is decided without panicking, how dispatch composes replies without panicking, and how overload refusals are built are all proven in Kani alongside `dht-decoder`.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_loop.spock`
- **Evidence:** `model dht_loop::*`, `driver dht_loop::*`, `harness bitmagnet_dht::dht_concurrent_supervisor::step::proofs::*`, `harness bitmagnet_dht::failed_receive::proofs::*`, `harness bitmagnet_dht::dht_responder::proofs::*`, `harness bitmagnet_dht::dht_dispatch::proofs::*`, `harness bitmagnet_dht::reply::proofs::*`
- **Proven:** No datagram or reply ever ends the loop; every ending carries its exact cause (stop, fault, or five consecutive receive failures) (`harness bitmagnet_dht::dht_concurrent_supervisor::step::proofs::neither_a_datagram_nor_a_reply_ends_the_loop`); The socket is declared gone if and only if the last five receives failed in a row, regardless of intervening events (`harness bitmagnet_dht::dht_concurrent_supervisor::step::proofs::only_five_failed_receives_in_a_row_mean_that_the_socket_is_gone`); A query takes a concurrency place only if available and admitted, releases it once, and never calls admission when no place is available (`harness bitmagnet_dht::dht_concurrent_supervisor::step::proofs::each_place_is_for_one_answer_or_given_back_at_once`); Failed-receive waits double from 100 ms to 800 ms and end at the fifth failure without arithmetic panic (`harness bitmagnet_dht::failed_receive::proofs::each_failure_in_a_row_waits_twice_as_long_and_the_fifth_is_the_last`); The four waits before giving up on a failed socket sum to exactly 1,500 ms (`harness bitmagnet_dht::failed_receive::proofs::the_socket_is_gone_one_and_a_half_seconds_after_the_first_failure`); Missing arguments return protocol error 203 before method dispatch, ping returns local_id, unknown methods return 204, and none panics or mutates the table (`harness bitmagnet_dht::dht_responder::proofs::missing_args_and_unknown_methods_never_panic_or_mutate_table`); find_node validates target, projects IPv4 and IPv4-mapped IPv6 nodes, returns typed NativeIpv6Node errors instead of panicking, and never mutates the table (`harness bitmagnet_dht::dht_responder::proofs::find_node_projects_nodes_or_returns_ipv6_error`); sample_infohashes preserves interval, count, and samples, projects IPv4 and IPv4-mapped IPv6 nodes or returns typed NativeIpv6Node errors, and never mutates the table (`harness bitmagnet_dht::dht_responder::proofs::sample_infohashes_projects_nodes_or_returns_ipv6_error`); get_peers validates info_hash, returns found peers with the issued token, and never mutates the table (`harness bitmagnet_dht::dht_responder::proofs::get_peers_found_returns_peers_with_issued_token`); get_peers projects closest IPv4 and IPv4-mapped IPv6 nodes with the issued token, returns NativeIpv6Node on native IPv6, and never mutates the table (`harness bitmagnet_dht::dht_responder::proofs::get_peers_closest_nodes_projects_or_returns_ipv6_error`); announce_peer rejects missing hashes or mismatched tokens with zero table writes, and on match records exactly one PutHash for the authorized hash and implied/explicit port without panicking (`harness bitmagnet_dht::dht_responder::proofs::announce_peer_requires_matching_token_and_records_exact_endpoint`); Responder success composes a y=r response envelope, clears request fields, and offers discovery for the exact requester node without panicking (`harness bitmagnet_dht::dht_dispatch::proofs::dispatch_success_composes_response_and_offers_discovery`); Protocol errors compose a y=r error envelope, clear request fields, and never trigger discovery (`harness bitmagnet_dht::dht_dispatch::proofs::dispatch_protocol_error_composes_error_without_discovery`); Native IPv6 local failures retain their typed cause, compose a generic 202 server error reply, and never trigger discovery (`harness bitmagnet_dht::dht_dispatch::proofs::dispatch_local_failure_composes_server_error_without_discovery`); Overload refusal envelopes preserve destination and transaction_id, clear request fields, and return code 201 without panicking (`harness bitmagnet_dht::reply::proofs::too_many_requests_reply_is_total_and_exact`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_concurrent_supervisor.rs`: Drives the Tokio select loop, socket receiver, semaphore permits, and reply/refusal senders according to `step.rs` and `failed_receive.rs`. Covered at level 3 by `driver dht_loop::*`, Semguard `rule dht-loop`, and `planted/paths.toml`, with explicit assumptions below.
- **Assumed:** The async supervisor loop routes every receive/answer/stop event through `step::Memory::after`, keeps reply send failures non-fatal, and releases each query permit on completion (`bitmagnet-rs/crates/bitmagnet-dht/src/dht_concurrent_supervisor.rs::DhtConcurrentSupervisor`, watched by `driver dht_loop::dht_loop`, `driver dht_loop::dht_loop_replies_fail`, `rule dht-loop`, `planted/paths.toml: a refusal that cannot be sent ends all refusals`, `planted/paths.toml: a reply that cannot be sent is not counted`, `planted/paths.toml: a reply keeps its place after its end`)
- **Refused:** L2: 13 in the same campaigns; L3: 3 in the same campaigns; 19 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** CI plants bugs in `step.rs`, `failed_receive.rs`, `dht_responder.rs`, `dht_dispatch.rs`, and `reply.rs` via `kani_controls.py` and requires the corresponding Kani proofs to refuse each; `dht_concurrent_supervisor.rs` loop assumptions are watched by `driver dht_loop::*`, `rule dht-loop`, and `planted/paths.toml`.
- **Bounds:** 12 queries, 12 failed receives, 2 replies and 2 refusals at a time, with a scripted socket and a paused clock. Kani proofs on `dht_responder.rs`, `dht_dispatch.rs`, and `reply.rs` cover arbitrary IPv4/IPv6 endpoints, all query methods, optional/zero IDs, arbitrary i64 ports, token match/mismatch, and 0-or-1 table entries; `dht-decoder` separately proves inbound decoding never panics.
- **Missing:** Nothing for level 5 on loop steps, failure waits, responder decisions, dispatch composition, and refusal envelopes. Async Tokio task/socket wiring in `dht_concurrent_supervisor.rs` is listed under `unproven` and `assumes` and checked by the driver; MD5 token derivation (`announce_token.rs`) and wire encoding (`krpc.rs`) remain tested at level 3.
- **Architecture:** Done: `step.rs`, `failed_receive.rs`, `dht_responder.rs`, `dht_dispatch.rs`, and `reply.rs` separate pure decisions from sockets, clocks, MD5 hashing, and Tokio tasks.
- **Way to L5:** Kani on loop transitions, failure backoff, responder query/effect decisions, dispatch envelope composition, and overload refusal construction, paired with Spock driver coverage on the async supervisor.
- **Done when:** The harnesses run in CI. A loop that ends at a datagram, one that never gives up, a wait of nothing, a place that is never free again, wrong argument precedence, writes on invalid announce tokens, wrong port selection, discovery on error, swapped response classes, and wrong overload codes are each refused.
- **Depends on:** [#221](https://github.com/dashed/bitmagnet/issues/221)

### dht-routing-tree

The routing tree is exactly the set of IDs that were admitted and not dropped, each with its own value, and its counts are true.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-routing-tree/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`dht-routing-tree`](../../../bitmagnet-rs/.semguard/rules/dht-routing-tree.dl)
- **Ways around it:** none known
- **Now:** L1, L5. CI checks theorems about the translated code, for every history, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md). They rest on Charon and Aeneas for the translation, which nothing proves.
- **Specification:** `bitmagnet-proofs/RoutingTree/Spec.lean`
- **Evidence:** `proof bitmagnet_routing_tree.*`
- **Proven:** After `new` and any calls of `put`, `get_mut` and `drop`, none has panicked, each has answered like a set of IDs, and the tree stands for that set (`proof bitmagnet_routing_tree.every_history`); `contains` says whether the ID is in the set (`proof bitmagnet_routing_tree.contains_is_membership`); `put` adds exactly the ID that it admits, and changes nothing otherwise (`proof bitmagnet_routing_tree.put_adds_or_changes_nothing`); `drop` removes exactly this ID, and says whether it was there (`proof bitmagnet_routing_tree.drop_removes_exactly`); An ID is admitted if and only if it is not the origin, not there yet, and has room by the written rule (`proof bitmagnet_routing_tree.admission_rule`); `count` is the number of IDs in the set (`proof bitmagnet_routing_tree.count_is_true`); In every branch the two cached counts are those of its two children. This is part of what `every_history` calls standing for a set (`proof bitmagnet_routing_tree.branch_counts_are_true`); Each bucket counts the IDs that share so many first bits with the origin. This is part of what `every_history` calls standing for a set (`proof bitmagnet_routing_tree.bucket_counts_are_true`); `closest` gives distinct IDs of the set, as many as are asked for or as there are (`proof bitmagnet_routing_tree.closest_is_distinct_members`); `closest` gives the first ones in the written order (`proof bitmagnet_routing_tree.closest_is_the_first`); `all` gives every ID of the set, once (`proof bitmagnet_routing_tree.all_is_every_member`); `get` gives the value that was put in for this ID, and nothing if the ID is not there (`proof bitmagnet_routing_tree.get_is_the_value`); A change through `get_mut` changes the value of this ID and nothing else (`proof bitmagnet_routing_tree.get_mut_changes_one_value`)
- **Refused:** 17 bugs planted in the code by [`planted/routing-tree.toml`](spec/planted/routing-tree.toml), when somebody starts them
- **About the controls:** CI plants bugs in the Rust code, translates it again, and Lean refuses the proofs. The one in `get` takes the proof of `get_is_the_value`. Each of the others takes that of `every_history` or of the theorems about `closest`. Most theorems keep their proof, because they speak of a tree that stands for a set, and after such a bug nothing says any more that the tree does.
- **Bounds:** At most `usize::MAX` calls after `new`.
- **Missing:** Outside of the proof: `bitmagnet-dht` converts its own type for an ID, which only tests cover, and the lock and the network around the table.
- **Architecture:** Done: a crate of its own without dependencies. `bitmagnet-dht` only converts its type for an ID.
- **Way to L5:** Aeneas translates the real code into Lean, and the theorems are about that translation: membership, counts, no panic, at most 160 levels, `closest`, and the rule of admission.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and planted bugs in the Rust code each break a proof.
- **Depends on:** [#219](https://github.com/dashed/bitmagnet/issues/219), [#38](https://github.com/dashed/bitmagnet/issues/38), [#101](https://github.com/dashed/bitmagnet/issues/101)

### dht-table

After every change, what the map by address names is there, and a hash has at most 50 peers, the ones that were named last.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/ktable_core.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`dht-table`](../../../bitmagnet-rs/.semguard/rules/dht-table.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. Kani proves the pure peer-retention, batching-equivalence, normalization, and reverse-address equivalence rules in `ktable_core.rs`, Semguard (`dht-table.dl`) confines `KTableCore` to `KTable`, and Spock drives the full `KTableCore` (catching all 10 planted bugs) on top of the Lean-proven `RoutingTree` (`dht-routing-tree`).
- **Specification:** `docs/dev/rust-rewrite/spec/dht_table.spock`
- **Evidence:** `model dht_table::*`, `driver dht_table::*`, `harness bitmagnet_dht::ktable_core::proofs::*`
- **Proven:** `last_of_each` keeps at most `limit` distinct hosts, retains each kept host's latest port in chronological order of last occurrence, and drops no host while below `limit` (`harness bitmagnet_dht::ktable_core::proofs::last_of_each_keeps_bounded_distinct_latest_peers_in_order`); Deduplicating incoming peers before chaining onto existing peers produces the exact same peer list and order as deduplicating the combined history (`harness bitmagnet_dht::ktable_core::proofs::last_of_each_batching_matches_combined_history`); `normalize_socket_addr` is idempotent and clears IPv6 flowinfo while preserving IP, port, and scope; `ReverseAddress` ignores port and flowinfo while keeping IPv4, IPv4-mapped IPv6, and distinct IPv6 scopes distinct (`harness bitmagnet_dht::ktable_core::proofs::reverse_address_and_normalization_ignore_port_and_flowinfo`); `is_same_host` is an equivalence relation identical to `ReverseAddress` equality (`harness bitmagnet_dht::ktable_core::proofs::is_same_host_matches_reverse_address_equivalence`)
- **Refused:** L2: 6 in the same campaigns; L3: 6 in the same campaigns; 10 bugs planted in the code by [`planted/dht-table.toml`](spec/planted/dht-table.toml), when somebody starts them; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Ten planted bugs in `KTableCore` (`planted/dht-table.toml`) are caught by `driver dht_table::*`; five Kani controls (`KTABLE` in `kani_controls.py`) verify the peer-deduplication, ordering, bound, normalization, and reverse-address proofs.
- **Bounds:** Bounded Kani proofs cover `last_of_each` up to 4 input peers (and 3+3 batched peers) for all host/port combinations and limits up to 4, plus all IPv4/IPv6 `SocketAddr`s for `ReverseAddress`, `normalize_socket_addr`, and `is_same_host`. Spock drives the real `KTableCore` through 200 seeds with 4 node IDs, 4 hash IDs, 3 addresses, 2 ports, and bucket capacity filled to the last place.
- **Missing:** Nothing for level 4 (`dht-table.dl` + private fields) or level 5 on `ktable_core`'s pure peer-retention and address-identity rules. The `HashMap`/`RoutingTree` glue inside `KTableCore` and the mutex in `KTable` stay covered at level 3 by `driver dht_table::*` and `planted/dht-table.toml`.
- **Architecture:** Done: added zero-stub Kani harnesses for `last_of_each`, batching equivalence, `ReverseAddress`, `normalize_socket_addr`, and `is_same_host` with 5 Kani controls.
- **Way to L5:** Kani proofs over `ktable_core.rs` pure rules + Semguard (`dht-table.dl`) + Spock driving the real `KTableCore` on top of the Lean-proven `RoutingTree`.
- **Done when:** The driver runs in CI, a table that refuses everything is refused, and so are planted bugs in both tables and the map by address.
- **Depends on:** [#219](https://github.com/dashed/bitmagnet/issues/219), dht-routing-tree

### dht-transactions

Each query ends exactly once: with the answer of the node that was asked, with its error, or with the timeout.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/transaction.rs`, `bitmagnet-rs/crates/bitmagnet-query-ids/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`dht-transactions`](../../../bitmagnet-rs/.semguard/rules/dht-transactions.dl)
- **Ways around it:** An answer that takes twice the timeout or longer ends the next query to the same node, if that has the same ID by chance.
- **Now:** L1, L2, L3, L5. Level 5 is for two parts of the promise: which answer belongs to which query, and which ID is free for a new one. That each query ends, and with the timeout if no answer came, is level 3: the driver shows it with the real registry, and no proof does. Which open query has which ID is decided in the crate `bitmagnet-query-ids`. CI checks theorems about its translation, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md#the-ids-of-the-open-queries): for every history, no two open queries have the same ID, only the first answer of the node that was asked counts, and a query is refused only if each ID is open or rests. They rest on Charon and Aeneas, which nothing proves. The ID of a query that was sent rests until twice the timeout after that, so a late answer ends no other query. An answer that comes after the time is up and before the end counts.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_transactions.spock`, `bitmagnet-proofs/QueryIds/Spec.lean`
- **Evidence:** `model dht_transactions::*`, `driver dht_transactions::*`, `proof bitmagnet_query_ids.*`
- **Proven:** Whatever calls come after each other, none panics or overflows, and each gets a reply that the specification allows (`proof bitmagnet_query_ids.every_history`); An answer goes to a query if and only if that is open, has this ID, asked this node and has no answer yet (`proof bitmagnet_query_ids.the_first_answer_reaches_its_own_query`); In any history, the answers that went to a query went to different ones (`proof bitmagnet_query_ids.no_query_is_answered_twice`); Two open queries never have the same ID (`proof bitmagnet_query_ids.no_two_open_queries_share_an_id`); Whoever had an ID before a new query has ended, and its rest is over, if `now` never goes back (`proof bitmagnet_query_ids.an_id_is_given_out_again_only_after_its_rest`); A new query is refused if and only if each ID belongs to an open one or rests (`proof bitmagnet_query_ids.a_query_is_refused_only_if_each_id_is_taken`); When a query ends, its ID is taken for exactly as long as it rests (`proof bitmagnet_query_ids.an_id_is_free_after_its_rest`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht/src/transaction.rs`: It has the lock, the clock and the channel to whoever waits, and ends a query in any case, also if nobody waits any more. The model and the drivers of `dht_transactions.spock` cover that.
- **Refused:** L2: 16 in the same campaigns; L3: 3 in the same campaigns; 15 bugs planted in the code by [`planted/query-ids.toml`](spec/planted/query-ids.toml), when somebody starts them
- **About the controls:** In the same campaigns: a broken model for each rule, and three broken registries. CI plants 15 bugs in the crate, translates it again, and Lean refuses the proofs about each. A test has to notice each of them too, and that run is started by hand, as is the one for the registry: [`dht-transactions`](spec/planted/dht-transactions.toml).
- **Bounds:** The proofs hold for any number of IDs up to 65,536 and any history, if `now` never goes back and comparing two addresses says whether they are the same. The model has 2 queries and 2 messages, or 3 queries and 1 message, with 2 nodes and 2 IDs. 12 queries and 16 messages with the real registry, on a paused clock and in one thread. An ID is in use for about 8 seconds, so more than 8,192 queries a second for that long are refused in part.
- **Missing:** Nothing for the answers and the IDs. A proof that each query ends, once, and with the timeout only if no answer came: that is up to the lock, the channels and the clock of the registry around the crate. They are driven in one thread, and one test lets an answer and the end of a query meet on two.
- **Architecture:** Done: a crate of its own without dependencies, which has no lock, no channel and no clock in it.
- **Way to L5:** Aeneas translates the real code into Lean. The specification has each query by itself, and the theorems say that one slot for each ID is enough. Spock for the protocol, driven on the real registry.
- **Done when:** An answer from another address, a second answer and an answer after the end are each shown to be ignored, and planted bugs for all three are refused. The pinned slean toolchain accepts the proofs in CI, and planted bugs in the crate each break one.
- **Depends on:** [#220](https://github.com/dashed/bitmagnet/issues/220), [#38](https://github.com/dashed/bitmagnet/issues/38)

### dht-addresses

Queries and connections of our own go only to addresses that somebody on the public network can have. Whoever asks us gets a reply, wherever the query came from.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/outbound.rs`
- **Programs:** `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`
- **Choke points:** Semguard's rule [`dht-addresses`](../../../bitmagnet-rs/.semguard/rules/dht-addresses.dl); `QueryWayOut::new\(` only in `bitmagnet-dht/src/dht_runtime.rs`; `Door::(new|default)\(` only in `bitmagnet-dht/src/outbound.rs`, `bitmagnet-dht-crawler/src/closer_nodes.rs`, `bitmagnet-dht-crawler/src/peer_wire_meta_info_requester.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. There are two ways out, both in one file: the sender for a query comes with the address that has passed, and only such an address can be connected to. Both programs count the refused ones. A Semguard rule finds whoever goes around them. Kani proves `Reach::pass` against an independent octet-range specification over every IPv4, IPv6, and port value. Unit tests also check the edges of each range and compare `NOT_PUBLIC` with Go's recorded ranges.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_addresses.spock`
- **Evidence:** `model dht_addresses::*`, `driver dht_addresses::*`, `harness bitmagnet_dht::outbound::proofs::*`
- **Proven:** `Reach::Public` accepts every IPv4 address and port if and only if the port is nonzero and outside every non-public range; `Reach::Anybody` accepts every IPv4 address (`harness bitmagnet_dht::outbound::proofs::every_ipv4_address_and_port_passes_if_and_only_if_public`); `Reach::Public` accepts IPv6 addresses if and only if they are IPv4-mapped public addresses with nonzero port; native IPv6 is refused by both `Reach::Public` and `Reach::Anybody` (`harness bitmagnet_dht::outbound::proofs::every_ipv6_address_and_port_passes_only_if_ipv4_mapped_and_allowed`)
- **Refused:** L2: 7 in the same campaigns; L3: 5 in the same campaigns; 3 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 1 bugs planted in the code by [`planted/dht-addresses.toml`](spec/planted/dht-addresses.toml), when somebody starts them
- **About the controls:** Kani planted-bug controls in `kani_controls.py` refuse a prefix range ending one bit early, accepting port 0, and passing non-mapped IPv6 addresses through `to_ipv4`. `planted/dht-addresses.toml` covers the door, driver, and Semguard boundary.
- **Bounds:** Kani proves `Reach::pass` without bounds over every IPv4 address (`2^32`), every IPv6 address (`2^128`), and every `u16` port (`2^16`). The Spock model has 2 nodes and 5 kinds of addresses; the driver runs 12 outbound queries/connections and 4 inbound replies per run. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5. The Semguard rule does not inspect standard-library sockets outside Tokio.
- **Architecture:** Done: `Door`, `Passed` and `QueryWayOut`, plus Kani proofs for `Reach::pass`.
- **Way to L5:** Kani for `Reach::pass`: every address and port gets the answer of an independent octet-range definition.
- **Done when:** The harnesses run in CI, and a range that ends one address too early is refused.

### dht-limits

Each address and the inbound total have a burst and a refill rate. A refusal takes no token. A cancelled wait returns its reservation only if there is no later one. Only full buckets may be dropped.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/rate_limit.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/rate_limit/rate.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `DhtInboundRateLimiter::new\(` only in `bitmagnet-dht/src/dht_runtime.rs`; `DhtOutboundRateLimiter::new\(` only in `bitmagnet-dht/src/dht_runtime.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. Kani checks the arithmetic of taking and returning tokens and dropping full buckets. The burst bound assumes in-range inputs at each step. The address count also assumes the global limit and retention window. The real limiters run against Spock. Separate tests check waiting and refusal counts. Recorded Go parity excludes cancellation. Go spends that token, while Rust returns the latest unused reservation.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_limits.spock`
- **Evidence:** `model dht_limits::*`, `driver dht_limits::*`, `harness bitmagnet_dht::rate_limit::rate::proofs::*`
- **Proven:** From any moment on, a bucket gives out no more than its burst and one for each interval that has passed, also if it was dropped in between or a token came back (`harness bitmagnet_dht::rate_limit::rate::proofs::nobody_gets_more_than_the_burst_and_one_for_each_interval`); Dropping a bucket changes what comes after it if and only if it isn't full (`harness bitmagnet_dht::rate_limit::rate::proofs::a_bucket_is_as_good_as_none_exactly_if_it_is_full`); The joint check admits exactly when both tokens are ready and reports a per-address refusal first (`harness bitmagnet_dht::rate_limit::rate::proofs::a_query_is_admitted_exactly_if_both_buckets_have_a_token`); Returning the latest token restores the next decision. An earlier return leaves a later reservation unchanged (`harness bitmagnet_dht::rate_limit::rate::proofs::a_token_that_comes_back_leaves_no_trace_unless_a_later_one_is_out`); A token has to wait only if the burst is used up, and only until there is one again (`harness bitmagnet_dht::rate_limit::rate::proofs::a_token_is_ready_as_soon_as_the_burst_allows`); Once the bucket of an address that asks is full, the whole burst can be used at once, and the next token after an interval (`harness bitmagnet_dht::rate_limit::rate::proofs::an_address_that_asks_has_its_whole_burst_after_a_pause`); Once the bucket of all that ask is full, the whole burst can be used at once, and the next token after an interval (`harness bitmagnet_dht::rate_limit::rate::proofs::all_that_ask_have_their_whole_burst_after_a_pause`); Once the bucket of an address that we ask is full, the whole burst can be used at once, and the next token after an interval (`harness bitmagnet_dht::rate_limit::rate::proofs::an_address_that_we_ask_has_its_whole_burst_after_a_pause`); A bucket is full again once the time to fill one has passed since its last token could be used (`harness bitmagnet_dht::rate_limit::rate::proofs::a_bucket_is_full_as_long_after_its_last_token_as_it_takes_to_fill_one`); When a token is taken, the last one of each other bucket was taken less than the longest wait and twice the time to fill a bucket ago (`harness bitmagnet_dht::rate_limit::rate::proofs::a_bucket_is_kept_less_than_the_longest_wait_and_twice_the_time_to_fill`); The inbound rates and retention bound allow at most 1,019 address buckets (`harness bitmagnet_dht::rate_limit::rate::proofs::there_are_never_more_than_1019_buckets_for_those_we_answer`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht/src/rate_limit.rs`: It finds the bucket of an address, holds the lock, asks the clock and waits. The model, the driver and the tests cover that.
- **Refused:** L2: 4 in the same campaigns; L3: 6 in the same campaigns; 19 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** Kani checks bucket steps for times up to 2^62 ns, positive intervals up to one second and refill times from one interval to a minute. It checks full bursts at the three DHT defaults. The inbound count argument checks a possible first excess up to 10,000 entries. The driver uses two named addresses, a crowd and a paused clock. See [the assumptions](spec/README.md#arithmetic-of-a-rate-limit).
- **Missing:** The map, mutex, monotonic clock, counters, timer and actual sends are outside the bucket proofs.
- **Architecture:** The clock and mutex stay with the adapters. Each bucket step takes its time as input.
- **Way to L5:** Kani on the Rust arithmetic, with the time to fill held constant in the general steps. Kani and CBMC are trusted.
- **Done when:** The harnesses and planted controls run in CI. The model and driver catch a forgotten share, unlimited admissions and refusal of every query.

### dht-one-question

Each maintenance lane asks at most one question per canonical IP address at a time, dispatches only to the canonical IP covered by its lane permit from a single address snapshot, holds a permit across queued/waiting/in-flight states, releases permits on completion/cancellation/stop, skips gone retained nodes, and excludes occupied addresses from KTable producer selection.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/one_each.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/node_lanes.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `OneEach::new\(` only in `bitmagnet-dht/src/node_lanes.rs`; `NodeLanes::new\(` only in `bitmagnet-dht/src/dht_discovered_node_scheduler.rs`, `bitmagnet-dht/src/node_lanes.rs`; `\.dispatch_addr\(` only in `bitmagnet-dht/src/dht_discovered_node_find_worker.rs`, `bitmagnet-dht/src/dht_discovered_node_ping_worker.rs`, `bitmagnet-dht/src/dht_sample_infohashes_worker.rs`; `\.live_addr\(` only in `bitmagnet-dht/src/node_lanes.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4. Verified across all four formal layers (Spock model checking and real Rust drivers, Everystate TLA+ statechart and trace conformance, unbounded Lean 4 inductive proofs and executable trace checker, and Ephyra randomized history generation against `OneEach`, `NodeLanes`, and `KTable`), plus single-snapshot `HeldNode::dispatch_addr` enforcement across `ping`, `find_node`, and `sample_infohashes` with deterministic move-before-dispatch regressions.
- **Specification:** `docs/dev/rust-rewrite/spec/one_question.spock`, `docs/dev/rust-rewrite/spec/one_question/OneQuestion.tla`, `bitmagnet-lean/Bitmagnet/Crawler/OneEach.lean`
- **Evidence:** `model one_question::*`, `chart one_question/*`, `driver one_question::*`, `theorem Bitmagnet.Crawler.OneEach.*`, `generated one_each_conformance`
- **Refused:** L2: 18 in the same campaigns; L3: 5 in the same campaigns; 2 bugs planted in the code by [`planted/one-question.toml`](spec/planted/one-question.toml), when somebody starts them
- **About the controls:** 12 Spock bug models, 6 Everystate bug configs, 5 Spock Rust driver negative controls, 3 Everystate/Lean trace-mutation negative controls, and `planted/one-question.toml` covering `one_each.rs`, `node_lanes.rs`, `ktable.rs`, and second-live-read dispatch regressions across the maintenance workers.
- **Bounds:** Spock models check 1-2 workers, 1-2 stages, 3-4 nodes, and 2-3 addresses exhaustively (safety and `everybody_is_asked` liveness); Everystate checks 1-2 lanes, 1-2 addresses, safety and temporal `Progress`; Lean 4 proves `per_lane_mutex`, `permit_bijection`, `clean_stop`, and `except_excludes_occupied` without bounds for arbitrary lanes, addresses, and capacities; Ephyra drives 48 randomized histories cross-checked with both Everystate and `Conformance/OneEach.lean` plus 200-run Spock drivers. Because Spock, Everystate, and Lean 4 model atomic dequeue-to-dispatch per canonical address key, concurrent retained-node moves between permit validation and dispatch are enforced structurally by `HeldNode::dispatch_addr` and verified by deterministic Rust dispatch regressions and `planted/one-question.toml` mutation controls.
- **Missing:** Rust-to-Lean code translation for level 5.
- **Architecture:** Done: `OneEach`, `NodeLanes`, single-snapshot `HeldNode::dispatch_addr` (`KTableNodeHandle::live_addr`), `KTable` `leave_out` exclusion, maintenance lane wiring, and `bitmagnet_dht_crawler_nodes_already_asked_total`.
- **Way to L4:** Spock exhaustive models and exec drivers, Everystate TLA+ statechart and `conform`, unbounded Lean 4 proofs in `Bitmagnet/Crawler/OneEach.lean`, Ephyra multi-oracle conformance in `one_each_conformance.rs`, and deterministic dispatch regressions with planted-bug controls.
- **Done when:** All four verification layers, single-snapshot dispatch regressions, and planted-bug negative controls pass in CI.

### dht-busy-address

Requests that wait for a busy address leave the places of the workers to the others.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/rate_limit.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L1, L2, L3. The longest wait belongs to the limiter, so no caller can leave it out, and `dht_busy_address.spock` drives the real `DhtOutboundRateLimiter` under a paused Tokio clock.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_busy_address.spock`
- **Evidence:** `model dht_busy_address::*`, `driver dht_busy_address::*`
- **Refused:** L2: 3 in the same campaigns; L3: 2 in the same campaigns; 2 bugs planted in the code by [`planted/dht-busy-address.toml`](spec/planted/dht-busy-address.toml), when somebody starts them
- **About the controls:** Planted bugs in `DhtOutboundRateLimiter::reserve` (ignoring `longest_wait`, refusing too early) are in `planted/dht-busy-address.toml`, plus intentional driver controls `bug_real_dht_busy_address_waits_without_limit` and `bug_real_dht_busy_address_refuses_everybody` in `dht_busy_address.spock`.
- **Bounds:** 7 places, 2 busy addresses, `LONGEST = 2` (1 turn/s under a paused Tokio clock), driven for 200 seeds of 40 steps against `DhtOutboundRateLimiter`.
- **Missing:** Nothing for level 3. Full crawler concurrency integration with peer-wire workers stays tested separately in `crawler-limits`.
- **Architecture:** Done: added Spock stdio driver (`rate_limit/drive.rs`, `drive-dht-busy-address.sh`) driving `DhtOutboundRateLimiter` against `dht_busy_address.spock`, with positive runs and negative controls.
- **Way to L3:** Drive the real `DhtOutboundRateLimiter` with `spock test`.
- **Done when:** It runs in CI, and a limiter without a longest wait is refused.

## DHT crawler

### crawler-stages

Each hash gets through the stages, or leaves for a reason that is counted.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`, `bitmagnet-rs/crates/bitmagnet-stage-ledger/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-stages`](../../../bitmagnet-rs/.semguard/rules/crawler-stages.dl); Semguard's rule [`stage-books`](../../../bitmagnet-rs/.semguard/rules/stage-books.dl); `\bFound\(\(\)\)` only in `bitmagnet-dht-crawler/src/stage/books.rs`; `JoinSet::new\(` only in `bitmagnet-dht-crawler/src/stage.rs`, `bitmagnet-dht-crawler/src/pipeline_supervisor.rs`, `bitmagnet-dht-crawler/src/observe_only_supervisor.rs`, `bitmagnet-program/src/http.rs`, `bitmagnet-dht/src/dht_concurrent_supervisor.rs`, `bitmagnet-dht/src/dht_crawler_maintenance_supervisor.rs`, `bitmagnet-dht/src/dht_discovered_node_find_worker.rs`, `bitmagnet-dht/src/dht_discovered_node_ping_worker.rs`, `bitmagnet-dht/src/dht_sample_infohashes_worker.rs`, `bitmagnet-api/src/import/owner.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. All six stages use one ledger (`bitmagnet-stage-ledger`), whose translated Rust code is proven in Lean (`stage-books` and `stage-loop`) for every limit and every history of calls: no call panics or overflows, every hash and result has exactly one fate, each exit reason matches its count, and the loop drains in a bounded number of turns. Spock proves the single-stage `any_size` invariants by induction. For valid counts across the six stages, Lean proves that accepted inputs equal the occurrences still queued or held plus recorded exits, including drops and writes in doubt. The total number of takes, handoffs and exits is at most twelve times the input count. Once intake closes, the model drains if cumulative counts never decrease and work makes progress whenever any remains. For a stage with valid counts, Lean characterizes when a result count fits its handoffs, drops and remaining capacity. Across observations the reader accepts, the confirmed save count and each of the fourteen exit counts never decrease.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_stages.spock`, `docs/dev/rust-rewrite/spec/stage_ledger.spock`, `bitmagnet-lean/Bitmagnet/Crawler/Flow.lean`
- **Evidence:** `model crawler_stages::*`, `driver crawler_stages::*`, `model stage_ledger::*`, `inductive stage_ledger::*`, `driver stage_ledger::*`, `proof bitmagnet_stage_ledger.*`, `theorem Bitmagnet.Crawler.Flow.counted`, `theorem Bitmagnet.Crawler.Flow.accepts_with_duplicates`, `theorem Bitmagnet.Crawler.Flow.counted_with_duplicates`, `theorem Bitmagnet.Crawler.Flow.Pipeline.budget`, `theorem Bitmagnet.Crawler.Flow.Pipeline.drains`, `theorem Bitmagnet.Crawler.Flow.Stage.results_fit_iff`, `theorem Bitmagnet.Crawler.Flow.Pipeline.saved_mono`, `theorem Bitmagnet.Crawler.Flow.exit_mono`
- **Runs too, and counts for no level:** `generated crawler_histories`, `generated crawler_histories::*`
- **Proven:** No ledger call panics or overflows, each answers like the specification, and every counter matches the true fate counts after any history (`proof bitmagnet_stage_ledger.every_history`); Every hash taken by a stage has exactly one fate (`proof bitmagnet_stage_ledger.no_item_is_lost`); Every result produced by a stage has exactly one fate (`proof bitmagnet_stage_ledger.no_result_is_lost`); Every worked hash either advances downstream or leaves for exactly one reason (`proof bitmagnet_stage_ledger.each_item_has_one_reason`); Each exit reason counter equals the exact number of hashes that left for that reason (`proof bitmagnet_stage_ledger.each_reason_is_true`); Interrupted items without doubt distinguish panics from drops while preserving earlier reasons (`proof bitmagnet_stage_ledger.an_interrupted_remainder`); When a side effect is possible, a panic counts the remainder as failed while other endings count it as unsure and record the abandoned action (`proof bitmagnet_stage_ledger.an_outstanding_action`); Between readings, unfinished items plus arrivals equal new exits plus items still unfinished (`proof bitmagnet_stage_ledger.items_between_readings`); For taken hashes, the stage loop finishes in a bounded number of turns regardless of task outcomes (`proof bitmagnet_stage_ledger.it_ends`); At stage exit no batch is at work, all places are free, and every hash and result is counted once (`proof bitmagnet_stage_ledger.nothing_is_left_at_the_end`); Each taken item contributes once to held items plus exits, and held items fit within configured stage capacity (`proof bitmagnet_stage_ledger.unfinished_items_fit`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`: Asks `Ledger::turn`, executes the chosen Tokio select/join step, and reports completions. Covered at level 3 by `driver crawler_stages::*`, `generated crawler_histories*`, and `planted/crawler-stages.toml`, with explicit assumptions below.
- **Assumed:** The driver infers arrivals from successful sends, including both routes into Scrape. Receivers report takes separately, including queued items discarded at shutdown. Pending requests give a lower bound on items still held (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/crawler_stages_drive.rs::state`, watched by `generated crawler_flow`, `generated crawler_sightings`); The loop makes the one call that belongs to the answer of `next`, and while it waits, the one for what has happened (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run`, watched by `driver crawler_stages::real_crawler`, `rule crawler-stages`, `planted/crawler-stages.toml: a stage ends as soon as its queue is empty`, `planted/crawler-stages.toml: the loop takes items although no place is free`); The loop hears that a task has ended only after the batch of that task has gone back into the books (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::see_through`, watched by `planted/crawler-stages.toml: the loop hears of the end of a task that is still going away`); The loop polls its deadline only on a wait with the guard set and reports it when ready (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run`, watched by `planted/crawler-stages.toml: the loop hears again that its time is up`)
- **Refused:** L2: 40 in the same campaigns; L3: 11 in the same campaigns; 31 bugs planted in the code by [`planted/stage-ledger.toml`](spec/planted/stage-ledger.toml), when somebody starts them
- **About the controls:** CI plants bugs in `bitmagnet-stage-ledger`, translates it again, and Lean refuses the proofs; `stage.rs` assumptions are watched by `driver crawler_stages::real_crawler`, `rule crawler-stages`, and `planted/crawler-stages.toml`.
- **Bounds:** The Aeneas/Lean proofs on `bitmagnet-stage-ledger` hold for fewer than `2^64` calls (and `6 * n + 2 <= u64::MAX` for a path to the end). The Spock driver runs 60 histories in each of five setups and 20 with lookup timeouts. The generated suite runs 1,000 histories with up to eight hashes. Lean checks the counts at settled steps in 64 histories and the normalized counts in 32 pairs with repeated offers. Rust checks the duplicate exits separately. In these histories each confirmed torrent produces one result for Scrape. The reader checks the confirmed save count at each observation. It compares that count and all fourteen exit counts across consecutive observations in the 64 histories. These comparisons assume the same ordered list of reasons in every reading.
- **Missing:** Nothing for level 5 on `bitmagnet-stage-ledger`. Outside the proof: the asynchronous Tokio loop in `stage.rs` (listed under `unproven` and `assumes` and checked by the driver). Balanced counts cannot show which hash left, whether every stage gave the right reason or whether a write in doubt committed; see `stage-books`, `stage-loop`, triage in [#226](https://github.com/dashed/bitmagnet/issues/226) and the two node workers in [#227](https://github.com/dashed/bitmagnet/issues/227).
- **Architecture:** Done: the books say what the loop does next, so that a proof can be about it.
- **Way to L5:** Aeneas/Lean proofs cover the translated ledger and its decisions about the next step. The driver checks the asynchronous loop against the model. For each stage, move its decisions into pure code proven in Kani or Lean.
- **Done when:** Each stage uses the module, no stage has a queue or a set of tasks of its own, and a hash that is dropped without a reason does not compile or is counted.
- **Depends on:** [#226](https://github.com/dashed/bitmagnet/issues/226), [#227](https://github.com/dashed/bitmagnet/issues/227), stage-books, stage-loop, [#38](https://github.com/dashed/bitmagnet/issues/38)

### node-answers

A get-peers or scrape plan offers the returned nodes in order and has one final outcome for the requested hash.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-node-answers/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `\blearns\(` only in `bitmagnet-dht-crawler/src/node_query.rs`; `\bafter_get_peers\(` only in `bitmagnet-dht-crawler/src/get_peers.rs`; `\bafter_scrape\(` only in `bitmagnet-dht-crawler/src/scrape.rs`
- **Ways around it:** none known
- **Now:** L1, L5. A refusal to send and a stop leave the table alone. Get-peers can pass on peers. Scrape passes on counts.
- **Specification:** `bitmagnet-proofs/NodeAnswers/Spec.lean`
- **Evidence:** `proof bitmagnet_node_answers.*`
- **Proven:** Get-peers returns the specified plan, including the no-peers outcome, without a panic (`proof bitmagnet_node_answers.get_peers_does_exactly_this`); Scrape returns the specified plan with the supplied counts on an answer, without a panic (`proof bitmagnet_node_answers.scrape_does_exactly_this`); The table update concerns the queried address and a result carries the requested hash and address (`proof bitmagnet_node_answers.it_is_about_what_was_asked`); The last action alone sends the hash on, records a reason to leave or gives it up on stop (`proof bitmagnet_node_answers.a_hash_ends_once_and_last`); The plan offers exactly the nodes in the answer, in order and including repeats (`proof bitmagnet_node_answers.each_named_node_goes_back`); Only an answer supplies a result and get-peers needs at least one peer (`proof bitmagnet_node_answers.only_an_answer_goes_on`); Only a question sent and left unanswered reports the queried address as silent (`proof bitmagnet_node_answers.only_silence_is_held_against_a_node`)
- **Assumed:** The caller keeps the hash it asked about (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/node_query.rs::ask`, watched by `planted/node-answers.toml: the caller takes the responding node's ID for the requested hash`); The scrape caller keeps peer addresses out of the routing table (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/scrape.rs::work`, watched by `planted/node-answers.toml: a scrape puts its ignored peer values in the table`); Each stage counts the nodes still waiting at the shared deadline (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/node_query.rs::send_back`, watched by `planted/node-answers.toml: the recursive nodes still waiting at the deadline disappear from the counts`)
- **Refused:** 5 bugs planted in the code by [`planted/node-answers.toml`](spec/planted/node-answers.toml), when somebody starts them
- **About the controls:** Five changes to the decisions must break the proofs. The [separate Rust checks](https://github.com/dashed/bitmagnet/actions/runs/52046559556/job/160927445736) also cover mixing up a node ID and a hash, putting ignored scrape peers in the table and losing the count of nodes left at the deadline in either stage.
- **Bounds:** One question and one outcome, for arbitrary hashes, node IDs, addresses, lists and scrape data.
- **Missing:** The caller supplies the question and interprets the reply. The proof covers the plan. Table effects, queue delivery, limits on fan-out and cancellation while waiting need separate checks. For recursive work to end, new work must be finite, time must advance and tasks must run or be dropped.
- **Architecture:** The two stages share the table decision and have separate decisions for peers and scrape counts.
- **Way to L5:** Lean compares the translated Rust decisions with the specified action list. The translation by Charon and Aeneas is trusted.
- **Done when:** CI reproduces the translation, checks the seven theorems with Lean and refuses the planted changes to the decisions.
- **Depends on:** [#227](https://github.com/dashed/bitmagnet/issues/227), crawler-stages, crawler-queues

### node-question-end

The stage decision keeps a successful result, gives up a stopped question and distinguishes a busy address from an unanswered request and an empty get-peers answer.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/node_query.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `\bfor_stage\(` only in `bitmagnet-dht-crawler/src/get_peers.rs`, `bitmagnet-dht-crawler/src/scrape.rs`
- **Ways around it:** The workers must use this decision and give its outcome to the books. Unit tests run the workers to input closure and read the counts.
- **Now:** L5. A scrape with counts may go on even without peers. Only silence and an empty answer end a get-peers lookup here.
- **Evidence:** `harness bitmagnet_dht_crawler::node_query::proofs::how_a_node_question_ends_in_the_stage`
- **Proven:** One question yields the original result, a distinct reason for leaving or a stop. A busy address leaves the lookup open. (`harness bitmagnet_dht_crawler::node_query::proofs::how_a_node_question_ends_in_the_stage`)
- **Refused:** 1 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Four changes discard all results, confuse an empty answer with silence, end a lookup at a busy address or charge an unsent scrape as unanswered.
- **Bounds:** One question, arbitrary byte values for the hash, source, peer and counts, zero or one peer and no returned nodes. Kani uses an unwind bound of three.
- **Missing:** This proof stops at the decision. It does not cover the task loop, actual delivery, table updates, interruption during a handoff or multiple questions.
- **Architecture:** Use one conversion from the plan to a result or a stage outcome for both workers.
- **Way to L5:** Kani runs both Rust planners and the conversion with each worker's reasons. It checks the resulting values, distinct reason slots and the get-peers lookup disposition.
- **Done when:** All five cases must be reached, including a result with distinct hash, source and peer. Each planted change must fail its stated assertion.
- **Depends on:** node-answers, stage-books, crawler-stages

### returned-nodes

For one answer, a successful offer counts one node and keeps just the rest. A deadline, closure or interruption accounts for all nodes still waiting, including the one being offered.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/node_query.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** The proof assumes that `send_back` starts with the right node count and passes on the queue result. Separate stage tests check the shared deadline for get-peers and scrape, and metadata delivery after the route closes for get-peers.
- **Now:** L5. After the last success or a refusal there is no more to offer. Dropping a task with work left counts only the nodes that still await an outcome.
- **Evidence:** `harness bitmagnet_dht_crawler::node_query::proofs::every_remaining_node_has_one_outcome`
- **Proven:** One offer leaves a shorter suffix exactly when it succeeds with more nodes to send. A refusal or drop charges the correct count once to its own reason. (`harness bitmagnet_dht_crawler::node_query::proofs::every_remaining_node_has_one_outcome`)
- **Refused:** 6 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Six changes omit a successful offer from the count, discard the rest after a success, lose the suffix at the deadline or at closure, count it twice or forget it on cancellation.
- **Bounds:** One step for any nonempty answer length up to `usize::MAX` and any shorter accepted prefix. The counts start with this answer alone and have no concurrent writers. Kani uses an unwind bound of three.
- **Missing:** This proof does not cover which nodes arrive, delivery, the deadline clock or totals over multiple answers. For recursion to end, new work must be finite, time must advance and tasks must run or be dropped.
- **Architecture:** Use one decision on the remaining nodes for both stages.
- **Way to L5:** Kani checks the production decision and its drop handler against a partition of the answer before and after dropping any remaining work.
- **Done when:** All seven cases must be reached, including a final success and a drop after a successful offer. Each of the six changes must fail at its predicted assertion.
- **Depends on:** node-answers, crawler-stages, crawler-queues

### crawler-queues

The stages never wait for each other in a circle, and a node on its way back waits for a second at most.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/queue.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage/books.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-queues`](../../../bitmagnet-rs/.semguard/rules/crawler-queues.dl); `\bmpsc::channel\(` only in `bitmagnet-dht/src/queue.rs`, `bitmagnet-dht/src/dht_discovery.rs`, `bitmagnet-dht/src/one_each.rs`, `bitmagnet-dht/src/dht_concurrent_supervisor.rs`, `bitmagnet-filesearch/src/engine/duck.rs`, `bitmagnet-importer/src/main.rs`, `bitmagnet-api/src/import.rs`; `\bHandedOn::Refused\b` only in `bitmagnet-dht-crawler/src/stage.rs`, `bitmagnet-stage-ledger/src/lib.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. Lean proves for arbitrary finite paths that forward paths rise and any cycle of active declared edges needs a tested return. Kani proves directly over `queue.rs` that `all_forward` rules out cycles for arbitrary edge tables, that the compiled `QUEUES` and `WAYS_BACK` tables are acyclic in forward edges, reach `PersistSource` in bounded hops, and require a `WAYS_BACK` edge on any closed walk, and that `classify_way_back_delivery` maps every reachable channel outcome (`Queued` / `Closed`). The stage loop and timed returns are exercised by Spock drivers, generated histories, and paused-clock tests.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_stages.spock`, `bitmagnet-lean/Bitmagnet/Crawler/Queues.lean`
- **Evidence:** `model crawler_stages::*`, `driver crawler_stages::*`, `theorem Bitmagnet.Crawler.Queues.*`, `test bitmagnet_dht_crawler::stage::tests::forward_queue_histories_have_no_circle`, `harness bitmagnet_dht::queue::proofs::*`
- **Runs too, and counts for no level:** `generated crawler_histories`, `generated crawler_histories::*`
- **Proven:** Any edge table passing `all_forward` strictly raises `Position::rank` on every walk and cannot form a forward cycle (`harness bitmagnet_dht::queue::proofs::forward_graph_check_rules_out_every_cycle`); The compiled `QUEUES` and `WAYS_BACK` tables have distinct ranks, reach `PersistSource` from every position, and force any closed walk through a timed `WAYS_BACK` edge (`harness bitmagnet_dht::queue::proofs::declared_queues_are_acyclic_and_every_cycle_uses_a_way_back`); `classify_way_back_delivery` maps every reachable reserved-slot delivery to `Queued` or `Closed` without confusing channel closure with queuing or timeout (`harness bitmagnet_dht::queue::proofs::way_back_delivery_maps_every_reachable_outcome`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`: Tokio async stage loop that lends `Handoff` values and drives `NextQueue` sends; covered at L3 by `driver crawler_stages::*`, `generated crawler_histories`, `test bitmagnet_dht_crawler::stage::tests::forward_queue_histories_have_no_circle`, `rule crawler-queues`, and `planted/crawler-stages.toml`; `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage/books.rs`: Mutex/clock wrapper around the Lean-proven `bitmagnet-stage-ledger`; covered at L3 by `driver crawler_stages::*`, `crawler-stages` L5 proofs, and `planted/crawler-stages.toml`
- **Assumed:** `WayBack::offer` enforces the caller's deadline with biased `tokio::select!` before delegating to `classify_way_back_delivery` (`bitmagnet-rs/crates/bitmagnet-dht/src/queue.rs::WayBack`, watched by `planted/crawler-stages.toml: a way back waits longer than it may`, `planted/crawler-stages.toml: a node goes back although its time is over`); Stages forward results only along declared `NextQueue` routes and never treat a refused handoff as handed on (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::Handoff`, watched by `planted/crawler-stages.toml: the results are handed on after the task has ended`, `planted/crawler-stages.toml: what the next stage refuses counts as handed on`)
- **Refused:** L2: 18 in the same campaigns; L3: 8 in the same campaigns; 4 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** Lean covers any finite path in a subset of the declared edges. Kani covers arbitrary 4-edge tables up to 7 hops, all compiled `QUEUES`/`WAYS_BACK` walks up to 7 hops, and all reachable way-back delivery outcomes. The paused-clock checks use one four-node answer per worker with room for one node, then one slot freed at 750 ms. Neither Lean nor Kani proves Tokio's timer, scheduling, locks, or maintenance channels.
- **Missing:** Clippy flags sends outside the sampler and the stage handoff. A sender kept alive without sending can still delay closure. Expiry needs a running clock and a poll of the waiting task.
- **Architecture:** Done: one type for all queues between the stages, with Lean path theorems and Kani proofs over `queue.rs`.
- **Way to L5:** Lean induction on paths plus Kani over `queue.rs`'s `all_forward`, `QUEUES`/`WAYS_BACK` graph checks, and way-back delivery classification.
- **Done when:** A queue that leads backwards does not compile, and no stage has a channel of its own.
- **Depends on:** crawler-stages, [#239](https://github.com/dashed/bitmagnet/issues/239)

### node-handover

Discovered nodes from `get_peers`, `scrape`, and `sample_infohashes` replies never block worker slots, stay within a bounded concurrency limit, account for every offered node once, and drain on shutdown.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/node_handover.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L1, L2, L3. Spock and Everystate check bounded concurrency, exact conservation, non-blocking worker handover, permit parity, shutdown drain, and zero-receiver stop-signal retention against six fault models. Lean proves unbounded conservation, bounded concurrency, monotonicity, stop/close drain, and stop retention for late offers across arbitrary bounds and operation lists. Spock drives the real Rust `NodeHandover` (plus four injected-fault controls), deterministic barrier tests reproduce and guard the zero-receiver subscribing race and the shared maintenance-to-downstream shutdown path, and Ephyra generates randomized concurrent histories cross-checked against both Everystate and Lean `Conformance.NodeHandover`.
- **Specification:** `docs/dev/rust-rewrite/spec/node_handover.spock`, `docs/dev/rust-rewrite/spec/node_handover/NodeHandover.tla`, `bitmagnet-lean/Bitmagnet/Crawler/NodeHandover.lean`
- **Evidence:** `model node_handover::*`, `chart node_handover/*`, `driver node_handover::*`, `generated node_handover_histories`, `theorem Bitmagnet.Crawler.NodeHandover.*`
- **Refused:** L2: 12 in the same campaigns; L3: 4 in the same campaigns
- **About the controls:** Six Spock fault models, six Everystate fault configs, four `spock test` broken drivers, negative controls in `node_handover_histories` (Everystate and Lean both reject silent drops, exceeded concurrency, and post-stop forwarding after a zero-receiver stop), and two planted bugs in `planted/crawler-stages.toml` (silent full drop and `watch::Sender::send(true)` losing stop with zero receivers).
- **Bounds:** Spock and Everystate check finite bounds (`MaxHandovers = 2`, `QueueCap = 1`, `MaxBatch = 2..3`). Lean proofs hold for arbitrary `Nat` bounds and arbitrary operation sequences. Real-code drivers and Ephyra histories run on a single-threaded Tokio runtime with paused time; deterministic barrier tests force the cross-thread zero-receiver subscribe race directly.
- **Missing:** Aeneas/Kani proof directly on the Rust implementation (`node_handover.rs` uses Tokio semaphore/watch/spawn). Arbitrary multi-threaded runtime scheduling beyond the barrier-forced subscribe race is not exhaustively explored.
- **Architecture:** Done: `NodeHandover` in `bitmagnet-dht` owns bounded non-blocking node fanout across `sample_infohashes`, `get_peers`, and `scrape`, retains stop via `watch::Sender::send_replace(true)` as the single stop source even with zero active receivers, and exposes `bitmagnet_dht_crawler_nodes_dropped_total`.
- **Way to L3:** Four-layer verification: Spock (`check` + `test` drivers), TLA+ / Everystate (`conform` + statechart), Lean 4 unbounded theorems + `Conformance.NodeHandover`, and Ephyra randomized history generation.
- **Done when:** All models, charts, drivers, Lean theorems, and randomized Ephyra histories pass, and every fault model and planted bug fails for its intended reason.
- **Depends on:** crawler-queues, crawler-stages

### cached-block-filter

Triage probes an in-memory blocked-torrents Bloom snapshot strictly within its capture-time TTL with zero database queries, discards and fails closed on slow reads that arrive already past TTL, preserves every locally committed block across concurrent stale refreshes and cap-overflow evictions, never pollutes the cache on failed writes, and fails closed on refresh errors.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/cached_blocked_torrents.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/downstream_composition.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`filter-cells`](../../../bitmagnet-rs/.semguard/rules/filter-cells.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3. Spock and Everystate check capture-time freshness across slow in-flight reads, fail-closed discard of reads arriving past TTL, local-block retention across concurrent stale refreshes and cap-overflow evictions, uncommitted-write isolation, bounded local overrides, fail-closed refresh errors, TTL expiration, and liveness against seven fault models. Lean proves unbounded capture-time freshness, slow-read expiry fail-closed, local-block retention, bounded overrides, no uncommitted overrides, fail-closed errors, and post-commit refresh visibility over arbitrary hashes, epochs, logical time, TTL, and caps. Spock drives the real Rust `CachedBlockedTorrents` with strict 9/9 action and 18/18 field coverage plus five injected-fault controls, and Ephyra cross-checks randomized concurrent histories against both Everystate (`-hidden 0`) and Lean `Conformance.CachedBlockFilter`. Save-time safety remains enforced directly against PostgreSQL by `blocked_until_the_end`.
- **Specification:** `docs/dev/rust-rewrite/spec/cached_block_filter.spock`, `docs/dev/rust-rewrite/spec/cached_block_filter/CachedBlockFilter.tla`, `bitmagnet-lean/Bitmagnet/Crawler/CachedBlockFilter.lean`
- **Evidence:** `model cached_block_filter::*`, `chart cached_block_filter/*`, `driver cached_block_filter::*`, `generated cached_block_filter_histories`, `theorem Bitmagnet.Crawler.CachedBlockFilter.*`
- **Refused:** L2: 16 in the same campaigns; L3: 5 in the same campaigns
- **About the controls:** Eight Spock fault models, eight Everystate fault configs, five `spock test` broken drivers, and four dual-oracle negative controls in `cached_block_filter_histories` (Everystate and Lean both reject lost local blocks, uncommitted overrides, fail-open errors, and clocking freshness from install instead of capture).
- **Bounds:** Spock and Everystate check finite bounds (`Hashes = {h1, h2}`, `TTL = 2`, `MaxLocal = 1`, `MaxEpoch = 3`). Lean proofs hold for arbitrary `Nat` hashes, unbounded logical time, TTL, override cap, and operation sequences. Drivers and Ephyra histories run on a single-threaded Tokio runtime with paused time and zero-decrement Bloom test geometry.
- **Missing:** Aeneas/Kani proof directly on the Rust implementation (`cached_blocked_torrents.rs` uses Tokio `Mutex` and `Instant`). External blocks committed by other processes wait strictly less than one capture-time TTL (`60s`) before triage sees them; save-time safety still checks PostgreSQL directly under `SHARE_SQL`.
- **Architecture:** Done: `bitmagnet_blocking::read_filter` loads the 25 MB large object in one query; `CachedBlockedTorrents` caches it in RAM with single-flight refresh, capture-time `load_started_at` freshness enforcement (discarding and failing closed on reads arriving `>= refresh_interval`), epoch-tagged local overrides, and cap-eviction retry, wired in `downstream_composition.rs`.
- **Way to L3:** Four-layer verification: Spock (`check` + `test` drivers), TLA+ / Everystate (`conform -hidden 0` + statechart), Lean 4 unbounded theorems + `Conformance.CachedBlockFilter`, and Ephyra randomized history generation.
- **Done when:** All models, charts, drivers, Lean theorems, and randomized Ephyra histories pass, and every fault model and negative control fails for its intended reason.
- **Depends on:** blocked-stays-blocked, deleted-while-saved, filter-cells

### stage-split

Whatever budget and stages it is given, the split stays within the budget, each stage has at least one place and none more than its rate limit, and no other such split is faster.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-stage-places/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L1, L5. CI checks theorems about the translated crate, for every budget and any number of stages: it stays within the budget, each stage has a place and none more than its rate limit, no split is faster, none that is as fast costs less, a larger budget is never worse, there is an answer exactly if one is possible, and it ends without a panic. They rest on Charon and Aeneas, which nothing proves.
- **Specification:** `bitmagnet-proofs/StagePlaces/Spec.lean`
- **Evidence:** `proof bitmagnet_stage_places.*`, `proof StagePlaces.*`
- **Proven:** There is an answer if and only if `cost` and `held` of every stage are at least 1 and some split is possible. Each call ends, without a panic or an overflow (`proof bitmagnet_stage_places.places_has_an_answer_iff_there_is_one`); The places cost no more than the budget, each stage has at least one, and none has more than its limit (`proof bitmagnet_stage_places.the_places_stay_within_the_budget`); Whatever rate goes through all stages of another possible split, goes through all stages of this one (`proof bitmagnet_stage_places.no_split_within_the_budget_is_faster`); A split that is as fast has at least as many places in every stage, and costs at least as much (`proof bitmagnet_stage_places.none_as_fast_costs_less`); A larger budget has an answer too, and no stage has fewer places in it (`proof bitmagnet_stage_places.a_larger_budget_is_never_worse`); With rate limits, the best rate is the lower one of the best rate without them and of what each limit lets through (`proof bitmagnet_stage_places.a_rate_limit_caps_the_best_rate`)
- **Refused:** 11 bugs planted in the code by [`planted/stage-places.toml`](spec/planted/stage-places.toml), when somebody starts them
- **About the controls:** CI plants 11 bugs in the crate, translates it again, and Lean refuses the proofs about each. A test has to notice each of them too, and that run is started by hand.
- **Bounds:** The theorems have none. The tests compare with all possible splits for 65,340 small cases.
- **Missing:** Outside of the proof: what the crawler gives it, see the row about the crawler's stages. Faster means by the numbers that it is given, so nothing here is a rate of a real crawler.
- **Architecture:** Done: the split is a crate of its own without dependencies.
- **Way to L5:** Aeneas on that crate.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and planted bugs in the crate each break a proof.
- **Depends on:** [#225](https://github.com/dashed/bitmagnet/issues/225), [#235](https://github.com/dashed/bitmagnet/issues/235)

### stage-places

If a budget is set, the crawler's three stages have the places that the split gives them, for the measured proportions 2,784 : 236 : 1,569.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage_places.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`stage-places`](../../../bitmagnet-rs/.semguard/rules/stage-places.dl); `\bStagePlaces \{` only in `bitmagnet-dht-crawler/src/stage_places.rs`
- **Ways around it:** none known
- **Now:** L3. The command line tests read back the limits for sampling, finding peers and requesting metadata. They check that the chosen brake rate fits, no strictly faster split fits in the budget, and no stage has more places than that rate needs. Other settings have to stay the same. Without a budget, each stage gets its Go default (1 : 2 : 4) or an explicit limit. A budget and an explicit stage limit together are refused.
- **Evidence:** `test bitmagnet_dht_crawler::app_config::tests::budget_histories::the_limits_match_the_rate_at_the_edges`, `test bitmagnet_dht_crawler::app_config::tests::budget_histories::the_command_sets_the_limits_of_the_three_stages`, `generated crawler_places`
- **Refused:** 3 bugs planted in the code by [`planted/stage-places.toml`](spec/planted/stage-places.toml), when somebody starts them
- **About the controls:** The edge cases catch a swap, equal holding times, and falling back to Go's provisional proportions in `stage_places.rs`. They also catch an ignored budget in `app_config.rs`.
- **Bounds:** 24 budgets at scale 1, including 0, 4,589..=4,591, 8,000, 10,000 and the largest u64. The generated test tries 1,000 pairs, with budgets drawn across small edges, the exact-proportion boundary (4,588..=4,592), 0..=10,000 and the u64 range, and scaling factors from 1 to 100. Separate tests compare the defaults with Go's numbers for 20,000 scaling factors.
- **Missing:** The tests stop at the configuration of each stage. They do not measure how many places a running worker uses. The measured proportions (2,784 : 236 : 1,569 slot-seconds per saved torrent) are a static snapshot from a 12.1-hour steady-state run rather than an online adaptive split, and no stage has a rate limit set.
- **Architecture:** Done: one file makes the numbers of all three stages.
- **Way to L3:** A driver that builds the crawler's configuration from settings, and compares the places of each stage with the proven split.
- **Done when:** The driver runs in CI, and two stages that get each other's part, a wrong proportion and a budget that is ignored are each refused.
- **Depends on:** [#225](https://github.com/dashed/bitmagnet/issues/225), [#235](https://github.com/dashed/bitmagnet/issues/235)

### triage-row

For one admitted hash, ask peers for missing torrent or file data, scrape missing or stale counts and keep complete current data. Counts at the cutoff are current.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/info_hash_triage.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** This assumes an eligible hash with the final row chosen for that identity. The comparison uses the supplied clock value. The worker must still call this decision and send each accepted request to its chosen queue.
- **Now:** L5. A missing row, missing file details, unknown file count or omitted list that now fits requires get-peers. Otherwise a missing count requires a scrape. With both counts present, consult the clock and scrape if the timestamp is absent or older than the limit.
- **Evidence:** `harness bitmagnet_dht_crawler::info_hash_triage::proofs::each_row_has_the_right_route`
- **Proven:** The exact missing information determines the next route or ends triage for this row. Only a row with file data and both counts needs the clock. (`harness bitmagnet_dht_crawler::info_hash_triage::proofs::each_row_has_the_right_route`)
- **Refused:** 7 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Seven changes skip a missing row, lose a list exactly at the limit, confuse an unknown count with missing file data, accept just one count, refresh on equality, read the clock too early or route missing counts to get-peers.
- **Bounds:** One optional row, all four file states, optional counts, every u64 file limit, signed i64 timestamps in microseconds and every normalized Duration in seconds and nanoseconds. The unwind bound is three.
- **Missing:** A decision terminates with one need or none. It cannot guarantee delivery, database accuracy, filter behavior or progress when a dependency stops responding. [#226](https://github.com/dashed/bitmagnet/issues/226) covers the surrounding batch.
- **Architecture:** Use the same file and age policy for the worker and the proof, with a clock read only for complete counts.
- **Way to L5:** Kani compares the need, route and clock access with independent predicates on the row. The elapsed time uses microseconds. The Lean theorems elapsed_microseconds and duration_parts justify the conversion from nanoseconds on this grid.
- **Done when:** Reach all six needs, the current case and both reasons for a stale timestamp. Require all seven changes to fail at their named assertions.
- **Depends on:** crawler-stages

### triage-batch

Keep the first source for each identity, reject a foreign filter result as a whole and match the last row to each distinct permitted identity.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/info_hash_triage/batch.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** The batch creates its own empty directory. Each identity must have one independent cell. The proofs use a four-cell array. The worker uses a hash map keyed by the complete identity.
- **Now:** L5. Ask once per input identity. If the filter returns only offered identities, send its whole list to lookup, repeats included. Keep the first occurrence of each permitted identity in reply order. Only identities without a matching row need another question.
- **Evidence:** `harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::each_question_keeps_its_first_occurrence`, `harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::the_first_request_survives_the_filter`, `harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::each_key_gets_its_last_row_or_another_question`
- **Proven:** One question for each offered key, in first appearance order and with the position of its first request. (`harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::each_question_keeps_its_first_occurrence`); Reject every foreign occurrence or preserve the full question, distinct reply order and first source. (`harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::the_first_request_survives_the_filter`); Each permitted key takes its last matching row or enters the alternate query in reply order. (`harness bitmagnet_dht_crawler::info_hash_triage::batch::proofs::each_key_gets_its_last_row_or_another_question`)
- **Assumed:** The full-key map keeps one position per identity and never creates a position for an unknown reply (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/info_hash_triage/batch.rs::Directory`, watched by `test bitmagnet_dht_crawler::info_hash_triage::tests::reply_histories::each_batch_matches_all_twenty_bytes_of_a_hash`, `test bitmagnet_dht_crawler::info_hash_triage::tests::reply_histories::each_occurrence_has_one_destination_or_reason`, `generated triage_replies`)
- **Refused:** 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Five edits replace the original source, accept a partly foreign reply, shorten the lookup question, use the first row or ask again despite a row.
- **Bounds:** Four representative keys. First vary all three keys in a batch. For three distinct keys and a duplicate from another port, vary three filter entries and check a separate empty answer. For two permitted keys in reverse order and one blocked key, vary zero to three lookup rows. The unwind bound is five.
- **Missing:** The worker must still pass the right slices, apply the row decision, account for exits and deliver requests. This proves neither arbitrary batch sizes nor that a dependency eventually responds. See [#226](https://github.com/dashed/bitmagnet/issues/226).
- **Architecture:** Use one index for first occurrence, selection and row matching.
- **Way to L5:** Kani runs the batch operations. Compare the selected request with the first occurrence and the attached row with a backwards search, checking that the references point to those exact entries.
- **Done when:** Exercise empty, valid and foreign answers, repeated permitted keys, conflicting rows and missing rows. Each planted edit must fail its own assertion.
- **Depends on:** triage-row, crawler-stages

### hash-rests

A hash rests only after a lookup that did not get its torrent, never for longer than six hours, and changes nothing for another hash, unless that one has to make room.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-hash-rest/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L1, L2, L5. CI checks theorems about the translated code, for any number of lookups of any hashes in one bucket, however few places it has: a hash rests only for a reason, no rest is longer than six hours, whoever has to make room is the one whose rest is over first, and with a place for each hash nothing is forgotten. The proofs rest on Charon and Aeneas, which nothing proves.
- **Specification:** `docs/dev/rust-rewrite/spec/hash_rest.spock`, `bitmagnet-proofs/HashRest/Spec.lean`
- **Evidence:** `model hash_rest::*`, `proof bitmagnet_hash_rest.*`
- **Proven:** A hash rests only if less than six hours ago a lookup of it has failed, its metadata couldn't be read or its peers were too busy, and no later lookup has found it. Those that are there to compare with never rest (`proof bitmagnet_hash_rest.a_rest_has_a_reason`); Whatever the clock has said before, a hash that rests now no longer does at some minute within the next six hours, if nothing else happens (`proof bitmagnet_hash_rest.no_rest_is_longer_than_six_hours`); The end of a lookup changes nothing for any other hash, unless no place is free. Then the one whose rest is over first is forgotten (`proof bitmagnet_hash_rest.whose_rest_is_over_first_makes_room`); With a place for each hash, the code knows of each exactly the failures and the rest that the specification has (`proof bitmagnet_hash_rest.with_a_place_for_each_hash_nothing_is_forgotten`); Whether a hash may rest, and for whom, is up to the setting and its last two bits (`proof bitmagnet_hash_rest.the_last_two_bits_decide`)
- **Refused:** L2: 19 in the same campaigns; 13 bugs planted in the code by [`planted/hash-rest.toml`](spec/planted/hash-rest.toml), when somebody starts them
- **About the controls:** The model has 19 variants with a mistake, and Spock refuses each. The list of planted bugs has 13 in this crate. Lean refuses the proofs after each, and a test notices it.
- **Bounds:** The first two years of a process, less a few hours, but for the longest rest, which holds at any time. The code tells hashes apart by 41 bits of a mark, so two hashes with the same bits are one to it. The model has a few hashes and nodes.
- **Missing:** Nothing for level 5. Outside of the proof: that the mark comes from the hash, which bucket a hash has, and that each end of a lookup is told, see the next row. Nothing here says that rests bring more torrents.
- **Architecture:** Done: the rule and what is remembered are a crate of its own without a clock, input or output, and without dependencies.
- **Way to L5:** Aeneas on that crate.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and planted bugs in the crate each break a proof and a test.
- **Depends on:** [#121](https://github.com/dashed/bitmagnet/issues/121)

### hash-rests-in-the-crawler

If failed hashes are set to rest, each end of a lookup is remembered for the hash that it was about, and a hash of a sample goes on only if it doesn't rest.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_tried_info_hashes.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`resting-hashes`](../../../bitmagnet-rs/.semguard/rules/resting-hashes.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4. A driver takes the real memory, and what chooses the hashes of a sample, through histories from the model. Semguard finds whoever looks into the memory without this module, or makes a second one, and the lookup stages cannot run without `Lookups` or complete a hash without reporting its `EndsLookup` classification through `Reported<S>`. It is off by default, and then nothing is remembered but what the crawler already did.
- **Specification:** `docs/dev/rust-rewrite/spec/hash_rest.spock`
- **Evidence:** `model hash_rest::*`, `driver hash_rest::*`
- **Refused:** L2: 19 in the same campaigns; L3: 9 in the same campaigns
- **About the controls:** The driver runs the real code with nine mistakes planted, and Spock notices each. The list [`hash-rest`](spec/planted/hash-rest.toml) has 13 more in the surrounding code, each with a test that must notice it. Compile-time refusal controls for unbound `Lookups`, bypassed `Reported<S>`, and unclassified stage reasons are in `planted/hash-rests-in-the-crawler.toml`.
- **Bounds:** The driver runs 100 histories with a few hashes and forgets them on a clock. Separate unit tests exercise the stable filters with fixed decrement starts, one sample slot and no active rest.
- **Missing:** Nothing for level 4. Which `DhtLookupEnd` each error variant maps to remains a policy choice covered by tests. The filter for hashes that went on a short time ago may take a new hash for a known one.
- **Architecture:** Done: lookup stages implement `LookupStage` with an exhaustive `EndsLookup` reason mapping, run through `Reported<S>`, and require `.telling(lookups)` before `.run(...)` in production.
- **Way to L4:** Types (`LookupStage`, `Reported<S>`, `EndsLookup`, `.telling(lookups)` typestate) + Semguard (`resting-hashes.dl`), as in `crawler-stages`.
- **Done when:** A stage whose work on a hash ends without saying how doesn't compile.
- **Depends on:** hash-rests, crawler-stages

### stage-books

The books of a stage count each hash and each result once, and what each of its places does.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-stage-ledger/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`stage-books`](../../../bitmagnet-rs/.semguard/rules/stage-books.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. CI checks theorems about the translated code. For every limit and every history of calls: no call panics or overflows, each answers like the specification, and each number is how many hashes, results or places have that fate, or how many left for which reason. So no more batches work than the limit. CI plants bugs in that code, and Lean refuses the proofs.
- **Specification:** `docs/dev/rust-rewrite/spec/stage_ledger.spock`, `bitmagnet-proofs/StageLedger/Spec.lean`
- **Evidence:** `model stage_ledger::*`, `inductive stage_ledger::*`, `driver stage_ledger::*`, `proof bitmagnet_stage_ledger.*`
- **Proven:** No call panics or overflows, each answers like the specification, and each number is the true one, after any calls (`proof bitmagnet_stage_ledger.every_history`); Each hash that was taken has one fate (`proof bitmagnet_stage_ledger.no_item_is_lost`); Each result that was found has one fate (`proof bitmagnet_stage_ledger.no_result_is_lost`); What was worked on went on, or left for one reason (`proof bitmagnet_stage_ledger.each_item_has_one_reason`); Each number of a reason is how many hashes left for it (`proof bitmagnet_stage_ledger.each_reason_is_true`); With items left and no effect in doubt, the failed and dropped counts distinguish a panic from a drop. Both preserve earlier reasons (`proof bitmagnet_stage_ledger.an_interrupted_remainder`); When a side effect is possible, a panic counts the remainder as failed and adds no abandoned action. Every other ending counts the remainder as unsure and adds one abandoned action even if nothing remains. All drop waiting results and keep earlier reasons (`proof bitmagnet_stage_ledger.an_outstanding_action`); Between readings each stage keeps every earlier end by reason. Unfinished items plus arrivals equal new ends plus items still unfinished, per stage and in total (`proof bitmagnet_stage_ledger.items_between_readings`); Each place does one thing at a time, and there are as many as the limit (`proof bitmagnet_stage_ledger.each_place_does_one_thing`); The work on each batch goes on, or it has ended once (`proof bitmagnet_stage_ledger.no_work_is_lost`); Without a batch at work, all places are free (`proof bitmagnet_stage_ledger.every_place_is_free`)
- **Refused:** L2: 22 in the same campaigns; L3: 3 in the same campaigns; 31 bugs planted in the code by [`planted/stage-ledger.toml`](spec/planted/stage-ledger.toml), when somebody starts them
- **About the controls:** CI plants bugs in the Rust code, translates it again, and Lean refuses the proofs. The drivers have to notice the same bugs, in a list that is started by hand. They noticed every one in [run 51901636857](https://github.com/dashed/bitmagnet/actions/runs/51901636857), where each driver first passed without a bug. That run ends red because its machine lacked `z3` for the proof about the model.
- **Bounds:** Fewer than 2^64 calls. `Ledger::new` is not translated: it is one line that gives its `NonZeroU64` to `with_limit`. The translation by Charon and Aeneas is trusted.
- **Missing:** Inside `stage/books.rs`, whoever changes it has to keep the two together.
- **Architecture:** None.
- **Way to L5:** Aeneas translates the real code into Lean. The specification has each hash by itself, and the theorems say that the numbers of the code are the counts.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and each planted bug in the Rust code breaks a proof.
- **Depends on:** [#226](https://github.com/dashed/bitmagnet/issues/226), [#38](https://github.com/dashed/bitmagnet/issues/38)

### stage-loop

The loop of a stage ends once nobody can send any more or its time is up, if every batch at work ends or is dropped. It hears of all that can happen meanwhile, and at the end it holds nothing.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-stage-ledger/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-stages`](../../../bitmagnet-rs/.semguard/rules/crawler-stages.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. `Ledger::turn` returns the next step and whether to poll the deadline on a wait. CI checks theorems about its translation, for every limit, every size of a batch and every history of a loop that does what `next` says, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md). They rest on Charon and Aeneas for the translation, which nothing proves.
- **Specification:** `docs/dev/rust-rewrite/spec/stage_ledger.spock`, `docs/dev/rust-rewrite/spec/crawler_stages.spock`, `bitmagnet-proofs/StageLedger/Spec.lean`
- **Evidence:** `model stage_ledger::*`, `inductive stage_ledger::*`, `driver stage_ledger::*`, `driver crawler_stages::*`, `proof bitmagnet_stage_ledger.*`
- **Proven:** `next` always has an answer, and the books agree to the call that belongs to it (`proof bitmagnet_stage_ledger.nothing_panics`); Until the end, the loop can go on at once, or it waits for something that is still to come (`proof bitmagnet_stage_ledger.it_is_never_stuck`); The deadline is enabled until first heard, and no allowed history contains two notifications (`proof bitmagnet_stage_ledger.it_hears_its_deadline_at_most_once`); While it waits, it hears of each task that is left, and of the queue exactly while a place is free or after its end (`proof bitmagnet_stage_ledger.it_waits_for_all_that_can_happen`); There is a way to the end from everywhere, without a new hash (`proof bitmagnet_stage_ledger.there_is_a_way_to_the_end`); For the hashes that it took, it needs a bounded number of turns, whatever the tasks do (`proof bitmagnet_stage_ledger.it_ends`); After the loop hears of a timeout or a task panic, no batch starts. The loop needs at most one turn per outstanding task and per item still to drain, plus three (`proof bitmagnet_stage_ledger.it_stops_soon`); At the end no batch is at work, all places are free, and each hash and each result is in one counter (`proof bitmagnet_stage_ledger.nothing_is_left_at_the_end`); It says truly whether it is done, its time was up or a task has panicked (`proof bitmagnet_stage_ledger.it_says_how_it_ended`); No batch has more hashes than it may have (`proof bitmagnet_stage_ledger.no_batch_is_too_large`); At every prefix each take contributes once to the total of held items and exits. Items filling a batch or at work fit in the places at the configured batch size (`proof bitmagnet_stage_ledger.unfinished_items_fit`); A batch goes to work exactly if it is ready, there is room, and nothing has told the stage to end (`proof bitmagnet_stage_ledger.starts_while_there_is_room`); `next` says so before (`proof bitmagnet_stage_ledger.next_is_true`); After its end the stage takes nothing and starts nothing (`proof bitmagnet_stage_ledger.nothing_starts_after_the_end`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`: It asks `turn`, acts on the answer and waits with Tokio. What the proofs take for granted about it is under `assumes`. The driver of `crawler_stages.spock` runs it.
- **Assumed:** The loop makes the one call that belongs to the answer of `next`, and while it waits, the one for what has happened (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run`, watched by `driver crawler_stages::real_crawler`, `rule crawler-stages`, `planted/crawler-stages.toml: a stage ends as soon as its queue is empty`, `planted/crawler-stages.toml: the loop takes items although no place is free`); The loop hears that a task has ended only after the batch of that task has gone back into the books. When a task is dropped, that rests on Tokio, which drops all of it before it says so (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::see_through`, watched by `planted/crawler-stages.toml: the loop hears of the end of a task that is still going away`); The loop polls its deadline only on a wait with the guard set and reports it when ready (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run`, watched by `planted/crawler-stages.toml: the loop hears again that its time is up`)
- **Refused:** L2: 22 in the same campaigns; L3: 11 in the same campaigns; 31 bugs planted in the code by [`planted/stage-ledger.toml`](spec/planted/stage-ledger.toml), when somebody starts them
- **About the controls:** CI plants bugs in the ledger, translates it again, and Lean refuses the proofs. The drivers have to notice the same bugs, see `stage-books`. The bugs in the loop itself, which `assumes` names, are for the tests of `stage.rs`.
- **Bounds:** Fewer than `u64::MAX` calls. For a path to the end after `n` calls, `6 * n + 2 <= u64::MAX`. How long a batch takes is not bounded here. A loop that is dropped before its end closes the books and counts what is left, and only `stage-books` is about that.
- **Missing:** A proof about the loop itself. It is asynchronous, and `assumes` says what the theorems take for granted about it.
- **Architecture:** Done: the ledger says what comes next, without tokio and without a clock. The loop has a `match` on that, and only `stage.rs` and `stage/books.rs` can name the answer.
- **Way to L5:** Aeneas translates the ledger into Lean. The theorems are about every order in which the loop, the tasks and whoever sends can go on.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, each planted bug in the Rust code breaks a proof, and each assumption about the loop has something that watches over it.
- **Depends on:** stage-books, [#226](https://github.com/dashed/bitmagnet/issues/226), [#38](https://github.com/dashed/bitmagnet/issues/38)

### crawler-stop

A stop ends the crawler in time, from outside or inside, also with a silent database, and says what it cut off.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pipeline_supervisor.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`, `bitmagnet-rs/crates/bitmagnet-stage-ledger/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-stop`](../../../bitmagnet-rs/.semguard/rules/crawler-stop.dl); Semguard's rule [`crawler-stages`](../../../bitmagnet-rs/.semguard/rules/crawler-stages.dl); Semguard's rule [`stage-books`](../../../bitmagnet-rs/.semguard/rules/stage-books.dl); `OwnedPermit|mpsc::Permit` only in `bitmagnet-dht/src/one_each.rs`, `bitmagnet-dht/src/dht_discovery.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. The supervisor starts one clock whether the first trigger comes from outside, the runtime, maintenance or a downstream child. It is the clock of the program, which also hears the second signal (`stop-times` proves that the parts of a stop add up to the limit, and `crawler-order` proves the supervisor starts the clock once and stops stages when time is up). A stage on `stage.rs` accepts only a `StageStop` minted by the supervisor's `SupervisorStop`, ends in one place, and `bitmagnet-stage-ledger` proves that nothing starts after close and the loop terminates once senders and tasks finish.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_stages.spock`, `docs/dev/rust-rewrite/spec/stage_ledger.spock`, `docs/dev/rust-rewrite/spec/crawler_drain/Drain.tla`, `docs/dev/rust-rewrite/spec/crawler_lifecycle/Lifecycle.tla`
- **Evidence:** `model crawler_stages::*`, `driver crawler_stages::*`, `inductive stage_ledger::*`, `driver stage_ledger::*`, `chart crawler_drain/*`, `chart crawler_lifecycle/*`, `generated crawler_drain`, `generated crawler_lifecycle`, `proof bitmagnet_stage_ledger.*`, `harness bitmagnet_dht_crawler::pipeline_supervisor::exit_proofs::*`
- **Runs too, and counts for no level:** `generated crawler_histories`, `generated crawler_histories::*`
- **Proven:** After its end the stage takes nothing and starts nothing (`proof bitmagnet_stage_ledger.nothing_starts_after_the_end`); For the hashes that it took, the stage loop needs a bounded number of turns, whatever the tasks do (`proof bitmagnet_stage_ledger.it_ends`); After the loop hears of a timeout or a task panic, no batch starts, and termination takes at most one turn per outstanding task and remaining queued item plus three (`proof bitmagnet_stage_ledger.it_stops_soon`); The deadline is enabled until first heard, and no allowed history contains two notifications (`proof bitmagnet_stage_ledger.it_hears_its_deadline_at_most_once`); It says truly whether it is done, its time was up or a task has panicked (`proof bitmagnet_stage_ledger.it_says_how_it_ended`); At the end no batch is at work, all places are free, and each hash and each result is in one counter (`proof bitmagnet_stage_ledger.nothing_is_left_at_the_end`); There is a way to the end from everywhere, without a new hash (`proof bitmagnet_stage_ledger.there_is_a_way_to_the_end`); A clean external stop succeeds exactly when the four shutdown counts are zero; failure retains both abandoned write counts and both dropped totals capped at u64::MAX (`harness bitmagnet_dht_crawler::pipeline_supervisor::exit_proofs::a_clean_exit_requires_a_complete_drain`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs`: Awaits `StageStop` and Tokio task/queue events and relays each step to `Ledger::next`; covered at level 3 by `driver crawler_stages::*`, `generated crawler_histories*`, and `planted/crawler-stages.toml`, with explicit assumptions below.
- **Assumed:** The loop polls `StageStop` only while the ledger's deadline guard is enabled, reports `time_is_up` when ready, and carries out the action returned by `Ledger::next` (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run`, watched by `driver crawler_stages::real_crawler`, `rule crawler-stop`, `rule crawler-stages`, `planted/crawler-stages.toml: the loop hears again that its time is up`, `planted/crawler-stages.toml: a stage ends as soon as its queue is empty`); A task reports completion only after its batch is returned to `Books`, and Tokio drops aborted tasks before reporting them finished (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::see_through`, watched by `planted/crawler-stages.toml: the loop hears of the end of a task that is still going away`)
- **Refused:** L2: 32 in the same campaigns; L3: 11 in the same campaigns; 31 bugs planted in the code by [`planted/stage-ledger.toml`](spec/planted/stage-ledger.toml), when somebody starts them; 6 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Aeneas + Lean controls for `bitmagnet-stage-ledger` are in `planted/stage-ledger.toml`; Kani controls for `pipeline_supervisor::exit_proofs` are in `kani_controls.py`; compile-time refusal controls for `StageStop` are in `planted/crawler-stop.toml`; `.semguard/rules/crawler-stop.dl` plants bypasses for `SupervisorStop` and `test_stage_stop`; runtime loop assumptions are watched by `planted/crawler-stages.toml`.
- **Bounds:** None for `bitmagnet-stage-ledger` (up to `u64::MAX` calls) or `check_exit` (all `u64` counts). One stop for each run, with a paused clock, in the Tokio drivers: 96 serial histories and 96 paired histories with two items at each writer, using external, runtime and maintenance triggers and in-memory answers.
- **Missing:** Nothing for level 4 (`StageStop` / `SupervisorStop` + `crawler-stop.dl`) or level 5 on `bitmagnet-stage-ledger` and `check_exit`. Outside the proofs: the async Tokio select/join wiring in `stage.rs` and `pipeline_supervisor.rs` (checked at level 3 by `driver crawler_stages::*`, `generated crawler_drain`, `generated crawler_lifecycle`, and `planted/crawler-stages.toml`, with `stage.rs` listed under `unproven` and `assumes`).
- **Architecture:** Done: `stage::run` and all six stage workers now take `StageStop`, constructed in production only by `pipeline_supervisor::SupervisorStop` (gated by `.semguard/rules/crawler-stop.dl`), and the Lean stage-ledger theorems plus Kani exit proof cover termination and cutoff reporting.
- **Way to L5:** Types (`StageStop` / `SupervisorStop`) + Semguard (`crawler-stop.dl`) for L4. Aeneas and Lean for `Ledger::next` (`stage-loop`). Kani for `check_exit` (`crawler-exit`), `Course` (`crawler-order`), and stop time budgets (`stop-times`, [#205](https://github.com/dashed/bitmagnet/pull/205)). That a task ends when dropped and that Tokio wakes on the clock stay at level 3.
- **Done when:** A stage can't be started without the stop and its clock. A theorem for every history: once a stage is closed nothing starts, and its loop ends when nobody can send any more and each batch at work has ended or was dropped. A proof for every limit that the parts of a stop add up to it.
- **Depends on:** crawler-stages, crawler-order, stop-times

### crawler-limits

One reply gives no more than 200 peers, and a sample no more than 20 new hashes, both chosen at random. A query waits for its turn no longer than 20 seconds, and a node that was not asked stays in the table. The peers of one hash have five minutes together. A node is only asked for hashes if it is due, and chance decides which 60 of them are next.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_client.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/rate_limit.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/dht_sample_infohashes_worker.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/ktable.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/request_meta_info.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-limits`](../../../bitmagnet-rs/.semguard/rules/crawler-limits.dl); `Ok\(GetPeersResult \{` only in `bitmagnet-dht/src/dht_client.rs`; `\bDhtOutboundTurn\s*\{` only in `bitmagnet-dht/src/rate_limit.rs`; `\bDhtClient::new\(` only in `bitmagnet-dht/src/dht_runtime.rs`
- **Ways around it:** none known
- **Now:** L3, L4. The limits are Go's. Each belongs to what it limits: the client cuts the reply, a limiter can't be built without its longest wait, and the time of a hash starts where its first peer is asked. A refused turn is an answer of its own, and the workers of the crawler don't accept one that lacks it. Outbound DHT queries are structurally gated behind a one-shot turn from `DhtOutboundRateLimiter`.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_stages.spock`
- **Evidence:** `generated nodes_that_are_due`, `driver crawler_stages::real_crawler*`
- **Runs too, and counts for no level:** `generated peers_of_a_reply`, `generated turns_to_ask`
- **Refused:** 2 bugs planted in the code by [`planted/crawler-limits.toml`](spec/planted/crawler-limits.toml), when somebody starts them; 2 bugs planted in the code by [`planted/nodes-that-are-due.toml`](spec/planted/nodes-that-are-due.toml), when somebody starts them
- **Bounds:** 1,000 replies of up to 8,000 peers and 1,000 rows of up to 60 queries to one address within a minute, and 1,000 tables of up to 75 nodes, each compared with Go. The five minutes run on Go's real clock, so they are only in the drivers and in tests of their own.
- **Missing:** For level 2, a model of the line for an address. Level 4 is reached: no worker or module in `bitmagnet-dht` can send a query without a turn from `DhtRuntimeClient::admit`.
- **Architecture:** Done: `DhtClient` is sealed behind `DhtAdmittedQuery` and `DhtOutboundTurn`, so queries can only be sent through `DhtRuntimeClient::admit` / `admit_with`.
- **Way to L4:** Linear turn witness (`DhtOutboundTurn`), private `admitted` module boundary, and Semguard rule `crawler-limits`.
- **Done when:** No worker of the crawler can ask a node without `DhtRuntimeClient::admit`.

### crawler-exit

The crawler reports success to the frame exactly when it returned a clean external stop and its shutdown summary records no dropped items or abandoned writes.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pipeline_supervisor.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** `bitmagnet-dht-crawler-app/src/process.rs` obtains the snapshot, logs nonzero counts and passes the verdict to the frame. The proof assumes the supplied counts and flag. It covers neither the atomic reads nor the outcome of an unanswered database write.
- **Now:** L5. The final snapshot checks the optional pipeline result and returns either success or the four shutdown counts. A missing result or a failed stop is an error even at zero loss. The stages count rejections, timeouts and unknown outcomes of completed writer calls separately.
- **Evidence:** `harness bitmagnet_dht_crawler::pipeline_supervisor::exit_proofs::*`
- **Proven:** A clean external stop succeeds exactly when the four shutdown counts are zero. Failure retains both abandoned write counts and both dropped totals capped at u64::MAX (`harness bitmagnet_dht_crawler::pipeline_supervisor::exit_proofs::a_clean_exit_requires_a_complete_drain`)
- **Refused:** 6 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** The same changes are caught by tests in `planted/crawler-stages.toml`, including a successful stop and a child panic.
- **Bounds:** Kani varies the clean flag, the presence of the result and all ten loss counters over their full ranges. Other statistics are at their defaults. The supervisor tests cover completed runs. The stages driver tests a full drain and a cut with writes in flight.
- **Missing:** Nothing for this decision. The pipeline flag belongs to `crawler-order`, the reported counts to `crawler-stages` and the final process status to `program-end`.
- **Architecture:** Use one decision for the verdict and the counts in its error.
- **Way to L5:** Kani checks the production decision against sums calculated in u128.
- **Done when:** A missing or failed result, an ignored uncertain write and refusal of a clean stop each break the proof and a test.
- **Depends on:** crawler-order, crawler-stages, program-end

### crawler-order

The crawler is ready only while all its parts run. What ends it first starts the one clock of its stop, nothing is closed while a part may need it, and whatever still runs has been told to end. It says that the end was clean only if somebody asked for it and everything ended well.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/course.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** The proofs believe what the supervisor says has happened. That it says so, and that an order does what its name says, is only driven and tested. The order of the stages comes from their queues: each ends once the one before has let go of its queue, see `crawler-stages`.
- **Now:** L1, L2, L3, L5. The decisions are a machine without tokio. It hears what has happened and answers with orders, and the supervisor has one loop that carries them out. It gives the clean flag to `crawler-exit`, which also checks for lost or uncertain writes. The proofs are about every state that the machine can be in, so they hold for a history of any length and in any order.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_stages.spock`
- **Evidence:** `model crawler_stages::*`, `driver crawler_stages::*`, `harness bitmagnet_dht_crawler::course::proofs::*`
- **Proven:** The crawler is ready if and only if all parts have started and nothing has ended it (`harness bitmagnet_dht_crawler::course::proofs::it_is_ready_exactly_while_all_parts_have_started_and_none_has_ended`); Whatever ends the crawler first gives the order to start the clock, and nothing after it does so again (`harness bitmagnet_dht_crawler::course::proofs::a_stop_begins_once_with_the_first_thing_that_ends_the_crawler`); No order is given twice (`harness bitmagnet_dht_crawler::course::proofs::each_order_is_given_once`); The first queue is closed once the maintenance has ended, and not before (`harness bitmagnet_dht_crawler::course::proofs::the_first_queue_is_closed_exactly_when_the_maintenance_has_ended`); The network is told to end once all parts have ended, and not before (`harness bitmagnet_dht_crawler::course::proofs::the_network_is_told_to_end_exactly_after_all_parts_have`); The maintenance is dropped only once the time is up. The stages drop their work only then, or after something in the crawler has failed (`harness bitmagnet_dht_crawler::course::proofs::nothing_is_dropped_without_a_reason`); In a stop, whatever has not ended has been told all that it needs to end (`harness bitmagnet_dht_crawler::course::proofs::whatever_still_runs_has_been_told_to_end`); The crawler is over if and only if everything in it has ended (`harness bitmagnet_dht_crawler::course::proofs::it_is_over_exactly_when_everything_has_ended`); All of this is proven for the states that the invariant allows, and each step from one of them leads to another one (`harness bitmagnet_dht_crawler::course::proofs::whatever_happens_leads_to_a_possible_state`); The first state is one of them, and no order has been given in it (`harness bitmagnet_dht_crawler::course::proofs::a_course_begins_in_a_possible_state_and_has_told_nothing`); The end is clean if and only if somebody asked for it and everything in the crawler ended well (`harness bitmagnet_dht_crawler::course::proofs::an_end_is_clean_exactly_if_somebody_asked_for_it_and_everything_ended_well`)
- **Refused:** L2: 18 in the same campaigns; L3: 8 in the same campaigns; 23 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Bugs in the supervisor that carries the orders out are in the registry: `planted/crawler-stages.toml`.
- **Bounds:** None for the decisions. The supervisor around them is driven with 60 histories for each setup, a paused clock and one stop for each.
- **Missing:** Nothing for the decisions. Whether what was at work counts as saved, lost or unsure when the time is up belongs to the books of the stages.
- **Architecture:** Done: one machine, and one loop in place of three.
- **Way to L5:** Kani, with an invariant that each step keeps.
- **Done when:** A queue that is closed early, a second clock and a part that nobody told to end are each refused by a proof, and in the real supervisor by a test.

### maintenance-end

A stop from outside is a good end for the crawler's maintenance, in whatever order its tasks hear it. A task that had ended by itself, failed or panicked is reported.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_crawler_maintenance_supervisor.rs`, `bitmagnet-rs/crates/bitmagnet-dht/src/dht_crawler_maintenance_supervisor/ends.rs`
- **Programs:** `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`
- **Choke points:** Semguard's rule [`maintenance-end`](../../../bitmagnet-rs/.semguard/rules/maintenance-end.dl)
- **Ways around it:** A task that ends by itself in the moment between the supervisor's look and its word to the others counts as stopped. Its cause is still reported if it is a panic, a failed target or the end of the network.
- **Now:** L1, L2, L3, L5. One function says whether an end was good, and both programs use it. It is proven to say so exactly if a stop from outside ended every task and none failed.
- **Specification:** `docs/dev/rust-rewrite/spec/maintenance_stop.spock`
- **Evidence:** `model maintenance_stop::*`, `driver maintenance_stop::*`, `harness bitmagnet_dht::dht_crawler_maintenance_supervisor::ends::proofs::*`
- **Proven:** An end is good if and only if the stop came from outside, no task had ended before the others were told, and none failed. A panic gives no end at all (`harness bitmagnet_dht::dht_crawler_maintenance_supervisor::ends::proofs::an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task`); Without a panic, an end names exactly those that ended by themselves, in their order, and who was first (`harness bitmagnet_dht::dht_crawler_maintenance_supervisor::ends::proofs::an_end_names_who_ended_by_itself_and_who_was_first`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht/src/dht_crawler_maintenance_supervisor.rs`: It starts the tasks, hears each end from tokio, passes on a panic, and looks who has ended before it tells the others. The model and the driver of `maintenance_stop.spock` cover that.
- **Refused:** L2: 9 in the same campaigns; L3: 3 in the same campaigns; 9 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** The proof is for all 9 tasks, in any order. The model has 4 tasks, the driver all 9, on one thread and with tasks that only end. The race of the real tasks is tried 400 times on several threads.
- **Missing:** Nothing for level 5. Outside of the proof: tokio, which gives the supervisor each task's end once, and that the supervisor passes on a panic and looks who has ended before it tells the others. The model and the driver cover the last two.
- **Architecture:** Done: what the ends say is decided without a task or a channel.
- **Way to L5:** Kani, for every order of the ends.
- **Done when:** The harnesses run in CI. An end that hides who ended by itself, a failure or a panic is refused, and so is one that is never good.

### program-end

A program hears every signal, closes what it opened in order, ends within its limit whatever its work or a client does, and says that all went well only if that is true. A stop leaves each request the time that it may take.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-program/src/acquisition.rs`, `bitmagnet-rs/crates/bitmagnet-program/src/frame.rs`, `bitmagnet-rs/crates/bitmagnet-program/src/order.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`, `bitmagnet-filesearch`, `bitmagnet-importer`, `bitmagnet-processor`, `bitmagnet-search`, `bitmagnet-torznab`
- **Choke points:** Semguard's rule [`program-end`](../../../bitmagnet-rs/.semguard/rules/program-end.dl); `SignalKind::terminate|signal::ctrl_c\(` only in `bitmagnet-common/src/signals.rs`; `hyper(_util)?::server|serve_connection\(` only in `bitmagnet-program/src/http.rs`; `\.accept\(\)|TcpListenerStream|UnixListenerStream|TcpIncoming|\.serve_with_shutdown\(` only in `bitmagnet-common/src/accept.rs`
- **Ways around it:** The crawler passes the connection result straight to `Start::register_acquired` in `bitmagnet-dht-crawler-app/src/process.rs`. Cloning the pool must share it and the supplied closer must close it. Callers of `close_at_the_end` register their own resources. All other programs, also the `process_torrent` worker of `bitmagnet-processor`. The metrics: their server ends last and waits for nobody, so whoever asks for them at that moment may get a closed connection. Work that blocks every thread of tokio, and a start that blocks its own thread, stop the clock. For such a start there is `Start::blocking`. A task that blocks its thread also holds up the one that it woke last, as tokio gives that to no other thread. The frame itself is not such a task.
- **Now:** L1, L2, L3, L5. Work can't be made without the stop, and `main` can only return an end that the frame has made. What comes after what is decided without tokio: each step can be answered once, and only its answer leads on. Kani proves those decisions for every answer. The frame carries them out.
- **Specification:** `docs/dev/rust-rewrite/spec/program_frame.spock`
- **Evidence:** `model program_frame::*`, `driver program_frame::*`, `harness bitmagnet_program::order::proofs::*`, `harness bitmagnet_program::acquisition::proofs::only_an_acquired_resource_gets_a_closer`
- **Proven:** An acquisition error passes through without a closer. A successful acquisition gives its handle to one closer and a shared handle to the caller (`harness bitmagnet_program::acquisition::proofs::only_an_acquired_resource_gets_a_closer`); What was opened last is closed first, and nothing is closed while the work, a part beside it or a request may still use it (`harness bitmagnet_program::order::proofs::nothing_is_closed_while_somebody_may_use_it`); After each closer comes the one that was opened before it, also after a panic. Once the time is over, no other one comes (`harness bitmagnet_program::order::proofs::each_closer_comes_after_the_one_that_was_registered_behind_it`); A start that fails closes what it had opened until then, in the same order (`harness bitmagnet_program::order::proofs::a_start_that_fails_closes_what_it_has_opened`); A program with up to 4 closers says that all went well if and only if a signal stopped it, its work ended well, nothing of it is left, no request was lost, and each closer and the metrics server ended (`harness bitmagnet_program::order::proofs::a_program_is_clean_exactly_if_nothing_was_lost`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-program/src/frame.rs`: It hears the signals, runs the tasks and the clock, and answers each step of `order.rs`. That it answers with what really happened, and that it ends within its limit, is what the model and the driver of `program_frame.spock` cover.
- **Refused:** L2: 26 in the same campaigns; L3: 3 in the same campaigns; 15 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 5 bugs planted in the code by [`planted/paths.toml`](spec/planted/paths.toml), when somebody starts them
- **About the controls:** The real frame test `the_frame_closes_only_the_resource_it_acquired` checks acquisition failure, later startup failure, a signal during startup and a clean run. It observes the handle closed. Bugs that plain tests notice are in the registry too: `planted/programs.toml`.
- **Bounds:** The crawler registers one pool. Kani checks a single acquisition on an empty stack with arbitrary byte IDs for the handle and error, with an unwind bound of four. The proof about whole programs has up to 4 closers, those about one step any number. The driver has: 3 signals, 2 closers and 2 stops that the work asks for, with a paused clock and real sockets for HTTP. One client at a time, whose answer is longer than what the kernel takes, so that it is still being written when the stop comes. The metrics server and the signals are played by the driver. Real signals have a few fixed cases, and so have the comparison of a request's limit with the stop and the gRPC server — including unary and streaming answers longer than what HTTP/2 and the kernel buffer, read after the stop or cut when time is up. `run_command`, for a command that ends by itself, has tests with real processes, and is neither in the model nor driven.
- **Missing:** A proof that the frame gives the right answers: what it waits for, and how it tells a panic from a drop, is only driven.
- **Architecture:** Done for the decisions. The other programs move in one after the other.
- **Way to L5:** Types for the ways around it, and Kani for the decisions. Real signals, sockets and Tokio's clock stay at level 3, with the driver.
- **Done when:** The function is proven for every order of what can happen, and a frame that hides a loss is refused.
- **Depends on:** stop-times

### stop-times

A stop takes no longer than its limit, the work has its share of it, and a pod is asked for a grace period that is enough.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-program/src/stop.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-dht-observe`, `bitmagnet-torznab`
- **Choke points:** Semguard's rule [`stop-times`](../../../bitmagnet-rs/.semguard/rules/stop-times.dl)
- **Ways around it:** none known
- **Now:** L5. Proven for every limit, to the nanosecond. The parts of a stop add up to exactly the limit, or to a day if that is less.
- **Evidence:** `harness bitmagnet_program::stop::proofs::*`
- **Proven:** The parts of a stop add up to its limit, or to a day if that is less. The work has three quarters of it, or all but five seconds if that is more (`harness bitmagnet_program::stop::proofs::a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part`); If the limit is for the work alone, it has that time, or a day if that is less, and the rest five seconds (`harness bitmagnet_program::stop::proofs::the_work_can_have_a_time_of_its_own`); What comes after the work is shared out evenly (`harness bitmagnet_program::stop::proofs::each_part_of_the_end_has_its_share`); The grace period is the time to finish and two seconds more, in whole seconds, or none is asked for if 30 seconds are enough (`harness bitmagnet_program::stop::proofs::the_grace_period_is_the_shortest_that_is_enough`); A second signal never makes the stop longer (`harness bitmagnet_program::stop::proofs::a_second_signal_can_only_shorten_the_time_to_finish`); A program that only answers requests leaves each its time and a second more, for limits up to a second less than a day (`harness bitmagnet_program::stop::proofs::a_stop_leaves_a_request_its_time_if_that_is_less_than_a_day`)
- **Refused:** 13 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** This is about how the time is shared out, and not about how long a stop really takes. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5. Outside of the proof: tokio's clock, and that the frame keeps to these times, which is for `program-end`.
- **Architecture:** None was needed: `Times` has no clock.
- **Way to L5:** Kani, for every limit.
- **Done when:** The harnesses run in CI, and a wrong share, a wrong rounding and a stop without an end are each refused.

### save-in-doubt

Keep the exact prefix still in doubt between tries. For each completed part, count its outcome once and give both stages its reason, keeping the last error category. The stage must charge each answer to its own reason even when the batch stops just after it leaves. For two distinct keys with the second confirmed, release the eligible scrapes in order and keep the rest with their suppliers..

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/batch_write.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_torrent_worker.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_source.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_torrent.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** This assumes every try and release starts at the front. Saving must pass the actual widths and answer to InDoubt, apply the reported uncertainty to the right stage entry and use the actual end and omitted keys. A writer still in flight is a separate side effect in the stage ledger. The caller must pass the actual membership of the saved part and invoke this partition only after a confirmation.
- **Now:** L5. A lost reply adds the attempted prefix. A smaller retry cannot erase its siblings. Items leave in order, including any left out of a successful part. While a nonempty prefix remains, the stage treats the whole remaining group as unsure on shutdown. At the end, the decision of the retry loop and the error on its final attempt may differ. A key with no projected row goes with the first confirmed part. A planned key waits for confirmation of its own row.
- **Evidence:** `harness bitmagnet_dht_crawler::batch_write::proofs::only_items_still_in_doubt_keep_the_group_unsure`, `harness bitmagnet_dht_crawler::batch_write::proofs::a_part_has_one_end_and_keeps_the_last_error`, `harness bitmagnet_dht_crawler::persist_source::proofs::each_source_has_one_reason_even_at_a_stop`, `harness bitmagnet_dht_crawler::persist_torrent_worker::proofs::each_torrent_has_one_reason_even_at_a_stop`, `harness bitmagnet_dht_crawler::persist_torrent::proofs::only_confirmed_members_release_their_scrapes`
- **Proven:** The prefix has exactly the outstanding positions from unheard tries. Each reply reports whether the prefix is nonempty. Only success replaces the omission list. Failure returns the original error. (`harness bitmagnet_dht_crawler::batch_write::proofs::only_items_still_in_doubt_keep_the_group_unsure`); Exactly the counter of this end advances. Only a confirmed part succeeds. Failure keeps its last error category. The torrent and source reasons agree with the end and distinguish items left out. (`harness bitmagnet_dht_crawler::batch_write::proofs::a_part_has_one_end_and_keeps_the_last_error`); For each of two source answers the stage gives the ledger its own reason. Ending the batch after both departures does not charge either a second time. (`harness bitmagnet_dht_crawler::persist_source::proofs::each_source_has_one_reason_even_at_a_stop`); For each of two torrent answers the stage gives the ledger its own reason. Ending the batch after both departures does not charge either a second time. (`harness bitmagnet_dht_crawler::persist_torrent_worker::proofs::each_torrent_has_one_reason_even_at_a_stop`); For two distinct keys with only the second confirmed, the selection releases exactly the eligible scrapes in order. The rest keep their suppliers and order for the next part. (`harness bitmagnet_dht_crawler::persist_torrent::proofs::only_confirmed_members_release_their_scrapes`)
- **Refused:** 21 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Kani must refuse skipping the report on failure, losing the omission list, substituting a cause, keeping only the latest width, treating a busy reply as unknown, clearing all doubt on a partial release or keeping the last item in doubt after it leaves. It must also refuse a wrong counter, success or refusal in place of uncertainty, a substituted error or refusal of a confirmed part. For each stage it must catch counting an uncertain item as saved or an omitted one as refused. Kani also has to catch checking the wrong key, holding a scrape for an unplanned row or issuing a scrape without removing it.
- **Bounds:** The initial state and one reply and release from any prior prefix. All usize lengths and positions. The previous list has one key. A success names zero or two fixed keys. Each failure has one fixed cause. Separately, one end of any kind, five error categories with a fixed cause, all u64 counters with room for the increment and the pause time absent. The unwind bound is three. Each stage also checks two independent item answers in a fresh two-item batch with one place, stopping after both leave, with unwind bound ten. For one confirmed part with two fixed distinct keys, only the second is in the saved set. All planning flags and any two IPv4 suppliers, with unwind bound three.
- **Missing:** These decisions do not establish which writes committed, how the writer classified a database error, which identities it left out, whether a retry can finish or whether a scrape is delivered. The scrape proof leaves larger batches, other keys and membership answers, IPv6 and the saved-set lookup open.
- **Architecture:** Keep the pending prefix in InDoubt and tell the stage after each reply and release. Give counting and identifying the final outcome a single owner before either stage selects its reason.
- **Way to L5:** Kani compares the Rust decisions with membership of an arbitrary position in either unheard prefix after accounting for the items that left. For the end, it checks the counters, result, error category and both stages against an independent table. Worker tests check a stop between tries and the actual scrape requests when retries finish. The partition check compares the two actual vectors with the positions each request must occupy.
- **Done when:** A lost reply for a half must preserve doubt about its sibling only if that sibling was already in doubt. Once the last affected item leaves, a busy retry alone must not make the group unsure. A part ending in doubt even after a final refusal counts as unknown and cannot authorize a scrape. A confirmed part allows the items saved to proceed. The partition keeps both orders, gives each supplier exactly one position and advances every eligible request.
- **Depends on:** [#231](https://github.com/dashed/bitmagnet/issues/231), crawler-save, stage-books

### crawler-save

A torrent is saved together with a job that will read it, or not at all, and one that can't be saved costs no other.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_insert.rs`, `bitmagnet-rs/crates/bitmagnet-db/src/save_in_parts.rs`, `bitmagnet-rs/crates/bitmagnet-db/src/save_error.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/batch_write.rs`, `bitmagnet-rs/crates/bitmagnet-save-tries/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-save-tries/src/maybe_saved.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`save-outcome`](../../../bitmagnet-rs/.semguard/rules/save-outcome.dl); `INSERT INTO (public\.)?torrents\b` only in `bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-importer/src/rows.rs`; `\bSaved\s*(?:::\s*from_reply|\{\s*torrents)\b` only in `bitmagnet-dht-crawler/src/batch_write.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. The crawler writes torrents and requests their jobs in one transaction. When no name is blocked, `PgSaver::write` returns `NeedsJobs` with the jobs of that batch. Only `enqueue` can turn it into a transaction the caller can commit. A scrape needs no job. A waiting job can cover another save of the same payload. A running job alone cannot. A worker can read a later version. Each missing commit reply gives the caller an unknown result under [commit-outcome](#commit-outcome). All pure save-retry, part-outcome, error-classification, and doubt-tracking decisions (`bitmagnet-save-tries`, `save_in_parts.rs`, `save_error.rs`, `batch_write.rs`) are formally proven in Lean and Kani. For one torrent, three unheard attempts leave the batch unknown even if all three committed.
- **Specification:** `docs/dev/rust-rewrite/spec/crawler_save.spock`
- **Evidence:** `model crawler_save::*`, `proof bitmagnet_save_tries.only_confirmed_items`, `proof bitmagnet_save_tries.the_keys_each_reply_confirms`, `proof bitmagnet_save_tries.the_parts_balance`, `proof bitmagnet_save_tries.the_pending_prefix_is_exact`, `proof bitmagnet_save_tries.the_retry_stack_marks_each_position`, `proof bitmagnet_save_tries.while_checking_availability`, `harness bitmagnet_db::save_in_parts::proofs::only_a_confirmed_reply_ends_as_saved`, `harness bitmagnet_db::save_error::proofs::every_sqlstate_code_is_classified_by_the_table_and_never_unknown`, `harness bitmagnet_db::save_error::proofs::only_an_unanswered_commit_is_unknown`, `harness bitmagnet_dht_crawler::batch_write::proofs::only_items_still_in_doubt_keep_the_group_unsure`, `harness bitmagnet_dht_crawler::batch_write::proofs::a_part_has_one_end_and_keeps_the_last_error`, `driver crawler_save::*`, `generated crawler_saves`, `generated crawler_rows`, `generated crawler_scrapes`, `test save_pg::cases::three_unheard_attempts_leave_both_effects_or_neither`, `test save_pg::cases::a_job_that_read_the_first_save_does_not_cover_its_retry`, `test save_pg::blocked::the_writer_names_exactly_the_torrents_left_out`
- **Evidence from elsewhere:** `generated crawler_sighting_writes`: For 32 plans the six stages run with scripted replies and again with PostgreSQL, both with and without sampling. Independent reads check the fresh torrent, its job and both completed jobs after a later refresh; `generated crawler_retry_writes`: For each of two inputs and both supplier orders the six stages run seven acknowledged and eight exhausted single-torrent schedules. Independent reads check the version, source and job after each attempt. Only an acknowledged save releases a scrape
- **Proven:** An input position is eligible for downstream release if and only if its own part succeeded without omitting it (`proof bitmagnet_save_tries.only_confirmed_items`); For distinct submitted keys, confirmed keys form a duplicate-free subsequence of the input matching successive omission removals (`proof bitmagnet_save_tries.the_keys_each_reply_confirms`); Every split and terminal part balances the batch and preserves the order of waiting parts (`proof bitmagnet_save_tries.the_parts_balance`); A pending position is in the uncertain prefix if and only if some logged attempt containing it returned unknown (`proof bitmagnet_save_tries.the_pending_prefix_is_exact`); The current part and live retry stack entries mark every position consistently with the uncertain prefix (`proof bitmagnet_save_tries.the_retry_stack_marks_each_position`); Uncertainty flags remain exact after a write reply and while probing database availability (`proof bitmagnet_save_tries.while_checking_availability`); Only an `Ok(())` writer reply produces `Ended::Saved`; errors after prior doubt end as `Ended::Unknown` keeping the last error category and cause (`harness bitmagnet_db::save_in_parts::proofs::only_a_confirmed_reply_ends_as_saved`); Every 0..=5-byte ASCII SQLSTATE code maps to its specified `Answer` class and never returns `Answer::Unknown` (`harness bitmagnet_db::save_error::proofs::every_sqlstate_code_is_classified_by_the_table_and_never_unknown`); Only `CommitError::Unknown` produces `Answer::Unknown`; statement failures and `CommitError::RolledBack` never return `Answer::Unknown` (`harness bitmagnet_db::save_error::proofs::only_an_unanswered_commit_is_unknown`); The pending prefix tracks exact unheard positions across partial releases and failures without erasing siblings (`harness bitmagnet_dht_crawler::batch_write::proofs::only_items_still_in_doubt_keep_the_group_unsure`); Each finished part increments exactly one outcome counter and preserves the final error category and omitted-item reasons (`harness bitmagnet_dht_crawler::batch_write::proofs::a_part_has_one_end_and_keeps_the_last_error`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`: Builds and executes the PostgreSQL batch INSERT statements and reports blocked omissions. Covered at level 3 by `save_pg::*`, `generated crawler_saves`, `generated crawler_rows`, and `planted/crawler-saves.toml`.; `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs`: Runs the bounded PostgreSQL transaction, calls `ensure_process_torrent_jobs`, and returns the commit outcome. Covered at level 3 by `save_pg::*`, `generated crawler_saves`, `generated crawler_sighting_writes`, `generated crawler_retry_writes`, and `planted/crawler-saves.toml`.; `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_insert.rs`: Chunks prepared rows into bounded PostgreSQL multi-row INSERT statements. Covered at level 3 by `generated crawler_saves`, `generated crawler_rows`, and `planted/crawler-saves.toml`.
- **Assumed:** The PostgreSQL batch writer reports every omitted torrent key accurately and validates rows before starting a transaction (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs::Prepared`, watched by `test save_pg::blocked::the_writer_names_exactly_the_torrents_left_out`, `generated crawler_saves`, `generated crawler_rows`, `planted/crawler-saves.toml: a torrent that the writer refuses is tried again for ever`, `planted/crawler-saves.toml: only the first pieces of a batch are saved`); The PostgreSQL saver commits only after requesting classifier jobs in the same transaction and surfaces commit uncertainty verbatim (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs::PgDhtTorrentBatchWriter`, watched by `test save_pg::cases::three_unheard_attempts_leave_both_effects_or_neither`, `test save_pg::cases::a_job_that_read_the_first_save_does_not_cover_its_retry`, `rule save-outcome`, `planted/crawler-saves.toml: the answer to the COMMIT is thrown away`, `planted/crawler-saves.toml: a batch is rolled back and counts as saved`); Multi-row chunking writes every chunk of a large batch without dropping trailing rows (`bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_insert.rs::inserts`, watched by `generated crawler_saves`, `generated crawler_rows`, `planted/crawler-saves.toml: each table gets only the first rows of a large batch`)
- **Refused:** L2: 21 in the same campaigns; L3: 5 in the same campaigns; 25 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 13 bugs planted in the code by [`planted/save-in-parts.toml`](spec/planted/save-in-parts.toml), when somebody starts them
- **About the controls:** Planted-bug controls in `kani_controls.py`, `planted/save-in-parts.toml`, and `planted/crawler-saves.toml` cover retry/split decisions, SQLSTATE and commit error classification, part-outcome conversion, doubt tracking, and PostgreSQL writer/SQL behavior.
- **Bounds:** The Lean proofs on `bitmagnet-save-tries` hold for any prefix of replies and arbitrary batch size; Kani proves `save_error.rs` over all 0..=5-byte ASCII SQLSTATE codes and every `BoundedError`/`CommitError` variant, `save_in_parts.rs` over every `Result`/`End` combination, and `batch_write.rs` over all `usize` prefixes and error categories. The Spock model has two torrents and at most three batches, with one split per batch. The generated writer histories use up to 180 torrents. The Go comparison checks rows. With scripted answers the receiver checks final scrape order and the first supplier for one to eight offers over six names, and a regression test checks an unavailable probe after a lost reply releases only later confirmed unblocked rows. Separate PostgreSQL tests check all 8 three-attempt unheard commit/rollback schedules, running-job coverage across retries, and all 26 omission schedules on three distinct single-name torrents.
- **Missing:** Nothing for level 5 on the pure retry, error-classification, part-outcome, and doubt-tracking decisions. Outside the proofs: the SQL statements and PostgreSQL adapter wiring (`pg_torrent_batch_writer.rs`, `pg_save.rs`, `pg_insert.rs`), listed under `unproven` and `assumes` and covered at level 3 by PostgreSQL tests and generated campaigns.
- **Architecture:** Done: the translated `Trying` decision chooses whether to retry, split or finish a part, `SaveError` classifies every SQLSTATE and commit error with Kani proofs, `SavesInParts` applies `Trying` to actual items, and the crawler accounts for items left out by the writer.
- **Way to L5:** Lean proves properties of the translated `bitmagnet-save-tries` decision in a handwritten loop (`only_confirmed_items`, `the_keys_each_reply_confirms`, `the_parts_balance`, `the_pending_prefix_is_exact`, `the_retry_stack_marks_each_position`, `while_checking_availability`). Kani proves `save_error.rs`, `save_in_parts.rs`, and `batch_write.rs` against independent specifications. PostgreSQL SQL effects and adapter assumptions stay at level 3 with live PostgreSQL tests and generated campaigns.
- **Done when:** For any batch, prove that only confirmed saves count as saved, a lost reply cannot turn into a false refusal, every SQLSTATE and statement/commit error maps to its specified answer, and splitting preserves every item. The real loop must follow the proven decisions and finish given enough attempts that count. Keep `INSERT INTO queue_jobs` in one file of the workspace.
- **Depends on:** [#230](https://github.com/dashed/bitmagnet/issues/230), [#231](https://github.com/dashed/bitmagnet/issues/231), queue-covers-change, [#39](https://github.com/dashed/bitmagnet/issues/39)

### crawler-hybrid-rows

The crawler saves the files, summary, pieces and source under the chosen name of each hybrid torrent and leaves jobs that read those versions.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_torrent_worker.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_v2_lookup.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_torrent.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L3.
- **Evidence:** `test save_pg::canonical::both_orders_keep_the_rows_and_jobs_of_each_canonical_name`
- **Refused:** 4 bugs planted in the code by [`planted/crawler-saves.toml`](spec/planted/crawler-saves.toml), when somebody starts them
- **Bounds:** One crawler, two orders of 104 finds for 101 hybrid torrents, two files each. The last lookup key has two stored names. The lookup limit is set to 100. One worker has already read the old row.
- **Missing:** A worker stands in for the classifier and records versions. The proof of the plan assumes a resolved lookup. This test does not cover simultaneous saves by two crawlers.
- **Architecture:** Use the selected torrents for both the rows and the jobs.
- **Way to L3:** A fresh PostgreSQL connection checks the committed rows and both job payloads. The old claim finishes and both new claims must read the expected versions and finish. The scrape queue must carry each selected hash with the node that supplied it.
- **Done when:** Skipping the last lookup, mixing up pieces, using the last sender of a repeated hash or repeating the first torrent in the last job must fail even at the same row counts.
- **Depends on:** [#230](https://github.com/dashed/bitmagnet/issues/230), crawler-finds, crawler-save, queue-covers-change

### crawler-source-counts

A scrape updates each existing torrent with its own first counts in the batch, once, and adds no classifier job.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/persist_source.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_source_batch_writer.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L3. An unanswered source commit stays unknown. The worker does not repeat that observation. A later scrape can retry a statement that failed before commit.
- **Evidence:** `test save_pg::sources::each_scrape_keeps_the_first_counts_of_each_torrent_without_a_job`, `test save_pg::sources::an_unanswered_scrape_and_the_next_one_leave_the_running_job_alone`
- **Refused:** 2 bugs planted in the code by [`planted/crawler-saves.toml`](spec/planted/crawler-saves.toml), when somebody starts them
- **Bounds:** Two batches in opposite orders, each with two stored torrents, one duplicate and one missing parent. One source starts absent. The second batch clears a count on each source. A separate test loses the first reply after either commit or rollback, holds the existing job through the next scrape and checks that the same job finishes.
- **Missing:** The proof of first selection covers the input order. The worker tests check the counts and SQL bindings on these batches. They cannot tell the caller which unanswered writes committed.
- **Architecture:** Keep the counts attached to each torrent through deduplication and sorting.
- **Way to L3:** The real source worker writes the observations. A separate connection reads each hash, both counts, the number of sightings, torrent versions and the queue after each batch.
- **Done when:** Reversing the count arrays or taking the last observation fails even when the number of rows stays the same.
- **Depends on:** [#230](https://github.com/dashed/bitmagnet/issues/230), every-change-asks

### crawler-source-plan

For each name in a batch the name table selects the first observation, including its payload, exactly once.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-save-plan/src/names.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L5.
- **Specification:** `bitmagnet-proofs/SavePlan/Batch.lean`
- **Evidence:** `proof bitmagnet_save_plan.keeps_the_first_scrape`
- **Proven:** For any name the output contains exactly the first matching observation if present, with its payload, and nothing otherwise (`proof bitmagnet_save_plan.keeps_the_first_scrape`)
- **Refused:** 1 bugs planted in the code by [`planted/save-plan.toml`](spec/planted/save-plan.toml), when somebody starts them
- **Bounds:** At most `usize::MAX` observations in any order. Each name is 20 bytes. The payload is arbitrary.
- **Missing:** The loop in `persist_source.rs` is written by hand in Lean. It must start with an empty table, offer each name in order and keep the observation on a positive answer. Count estimates, SQL arguments and commits are outside the theorem.
- **Architecture:** Reuse the name table that decides whether a torrent name is new.
- **Way to L5:** For each name compare the selected observations with the first matching input, including its payload. The decision uses the translated Rust table.
- **Done when:** Lean proves the equality and a successful return for every batch within the bound. Omitting the insertion of a new name breaks that proof.
- **Depends on:** [#230](https://github.com/dashed/bitmagnet/issues/230), crawler-source-counts

### crawler-finds

Of the finds of a batch, those are saved whose metadata is right and whose torrent is not saved under another name, each torrent once, and none is lost without a reason.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-save-plan/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-save-plan/src/names.rs`, `bitmagnet-rs/crates/bitmagnet-save-plan/src/chunks.rs`, `bitmagnet-rs/crates/bitmagnet-save-plan/src/stored.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `\bLookup::new\(` only in `bitmagnet-dht-crawler/src/persist_torrent_worker.rs`; `\bBatch::empty\(` only in `bitmagnet-dht-crawler/src/persist_torrent.rs`
- **Ways around it:** none known
- **Now:** L1, L5. CI checks theorems about the translated code, for every batch and in any order, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md). They rest on Charon and Aeneas for the translation, which nothing proves.
- **Specification:** `bitmagnet-proofs/SavePlan/Spec.lean`
- **Evidence:** `proof bitmagnet_save_plan.a_lookup_is_whole_and_keeps_the_least_names`, `proof bitmagnet_save_plan.each_find_has_one_verdict`, `proof bitmagnet_save_plan.it_follows_the_rule`, `proof bitmagnet_save_plan.no_torrent_is_saved_twice`, `proof bitmagnet_save_plan.what_is_saved_is_right`, `proof bitmagnet_save_plan.nothing_is_lost`, `proof bitmagnet_save_plan.each_row_is_in_one_chunk`, `proof bitmagnet_save_plan.selected_rows_keep_their_payloads`
- **Proven:** One misplaced row rejects the entire reply. Otherwise each full hash gets exactly the least primary name returned for it, if any. (`proof bitmagnet_save_plan.a_lookup_is_whole_and_keeps_the_least_names`); Each find gets exactly one verdict, and nothing panics (`proof bitmagnet_save_plan.each_find_has_one_verdict`); The verdict is that of the written rule, which looks at all finds before (`proof bitmagnet_save_plan.it_follows_the_rule`); No two finds of a batch that are saved have the same name or are the same torrent (`proof bitmagnet_save_plan.no_torrent_is_saved_twice`); What is saved has the metadata of its name, and the database had it under no other name when it was asked (`proof bitmagnet_save_plan.what_is_saved_is_right`); If the metadata of all finds is right, each is saved, or its name is, or the same torrent under the name that came first, or the database has it under another name (`proof bitmagnet_save_plan.nothing_is_lost`); Each row is in one chunk, in its place, and no chunk is empty or larger than the limit (`proof bitmagnet_save_plan.each_row_is_in_one_chunk`); The exact chunks keep each chosen name once in order with its own occurrence payload (`proof bitmagnet_save_plan.selected_rows_keep_their_payloads`)
- **Refused:** 12 bugs planted in the code by [`planted/save-plan.toml`](spec/planted/save-plan.toml), when somebody starts them
- **About the controls:** CI plants bugs in the Rust code, translates it again, and Lean refuses the proofs.
- **Bounds:** At most `usize::MAX` finds or rows. Each lookup asks about distinct full hashes.
- **Missing:** The loops that ask the crate are written by hand in Lean: `persist_torrent.rs` shows a batch each find once, and `chunks.rs` goes through the rows. The driver of `crawler_save.spock` runs both. The handwritten caller pairs each occurrence with its own payload. The lookup proof covers one reply. The worker supplies positions and passes on names only after the last row. Binary search, database answers, retries and retaining earlier pages are outside the proof. File and piece projection, exclusions by the writer, job encoding and SQL commits need separate checks. Two crawlers can still save a torrent under both of its names, see torrent-two-names.
- **Architecture:** Done: a crate of its own without dependencies.
- **Way to L5:** Aeneas translates the real code into Lean. The specification looks at all finds before, and the code only at the names and pairs that it keeps.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and each planted bug in the Rust code breaks a proof.
- **Depends on:** [#230](https://github.com/dashed/bitmagnet/issues/230), crawler-save

### metadata-exchange

Metadata from a peer is put together completely and in order, or not at all, and it is compared with the hash that this peer was asked for.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-metadata-exchange/src/lib.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`metadata-exchange`](../../../bitmagnet-rs/.semguard/rules/metadata-exchange.dl)
- **Ways around it:** none known
- **Now:** L2, L3, L4, L5. All decisions between the first bytes to a peer and the comparison are in one crate without I/O. There are theorems about its translated code, for every size, every message and every order: no panic, no more bytes than the metadata has, each piece in its place, and a peer that sends each piece once is heard. They rest on Charon and Aeneas for the translation, which nothing proves. Recorded answers of Go run through the crate too.
- **Specification:** `docs/dev/rust-rewrite/spec/metadata_exchange.spock`, `bitmagnet-proofs/MetadataExchange/Spec.lean`
- **Evidence:** `model metadata_exchange::*`, `driver metadata_exchange::*`, `proof bitmagnet_metadata_exchange.*`
- **Runs too, and counts for no level:** `generated metadata_exchange`
- **Proven:** Whatever a peer sends, no step panics or overflows, and metadata comes out exactly if the specification has some, and then the same (`proof bitmagnet_metadata_exchange.every_exchange`); Metadata comes only from a peer that answered about the hash that it was asked for, and it goes to the comparison with that hash (`proof bitmagnet_metadata_exchange.metadata_is_for_the_hash_that_was_asked_for`); The metadata is as long as the peer has offered, and each piece of it is what a message brought under that number (`proof bitmagnet_metadata_exchange.metadata_is_the_pieces_in_order`); A peer that sends each piece once, in any order and with other messages between them, is heard, and exactly its metadata comes out (`proof bitmagnet_metadata_exchange.a_peer_that_has_the_metadata_is_heard`); In any state that can be reached, a message is taken exactly if the specification takes it (`proof bitmagnet_metadata_exchange.every_message`); An offer is taken exactly if its size and its number are allowed, and then nothing has arrived yet (`proof bitmagnet_metadata_exchange.an_offer_begins_with_nothing`); The pieces that are kept never have more bytes than the metadata, which has less than 10 MiB (`proof bitmagnet_metadata_exchange.never_more_than_the_metadata`); It waits only while a piece is missing, so it ends at the latest with as many pieces as there are (`proof bitmagnet_metadata_exchange.it_waits_only_while_a_piece_is_missing`); Our greeting is the one of the protocol, with the hash that we want (`proof bitmagnet_metadata_exchange.we_greet_as_the_protocol_says`)
- **Refused:** L2: 12 in the same campaigns; L3: 3 in the same campaigns; 24 bugs planted in the code by [`planted/metadata-exchange.toml`](spec/planted/metadata-exchange.toml), when somebody starts them
- **About the controls:** CI plants bugs in the Rust code, translates it again, and Lean refuses the proofs. A test of the crate gives a wrong answer for each of them. Among them: a piece behind the ones that come after it, a rejection that is passed over, a limit that is off by one, a hash that isn't compared, and every peer refused.
- **Bounds:** The theorems have none for the crate. Sockets, time limits, bencode and the length of a message are outside of it, and only driven: metadata with one to three pieces and up to six messages in the model, up to four pieces in the histories.
- **Missing:** Outside of the proof: the socket, the time limits, bencode and the length of a message. How many peers are asked for one hash is part of `metadata-rules`.
- **Architecture:** The crate is new.
- **Way to L5:** Aeneas translates the real code into Lean. Spock drives the real requester with a peer that lies, and Ephyra cuts what the peer sends anywhere.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and each planted bug in the Rust code breaks a proof.
- **Depends on:** [#228](https://github.com/dashed/bitmagnet/issues/228)

### metadata-rules

A torrent is handed to the save exactly if its metadata has the hash that was asked for, can be saved and is wanted. Its hash is blocked only if it could be saved and isn't wanted. Each peer is asked at most once and in order, and one that was busy gets one more turn after all others, until one has the metadata or the time is up.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-metadata-rules/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-metadata-rules/src/lookup.rs`, `bitmagnet-rs/crates/bitmagnet-metainfo/src/admission.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`metadata-rules`](../../../bitmagnet-rs/.semguard/rules/metadata-rules.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5. What is taken, what becomes of a hash whose metadata isn't, whom to ask next and when to stop is in one crate without I/O. There are theorems about its translated code, for all facts about metadata, any number of peers and whatever they give. They rest on Charon and Aeneas for the translation, which nothing proves.
- **Specification:** `docs/dev/rust-rewrite/spec/metadata_admission.spock`, `bitmagnet-proofs/MetadataRules/Spec.lean`
- **Evidence:** `model metadata_admission::*`, `driver metadata_admission::*`, `proof bitmagnet_metadata_rules.*`
- **Runs too, and counts for no level:** `generated metadata_admission`
- **Proven:** Whatever the facts are, the rules don't panic, and what they make of the metadata is what the specification says (`proof bitmagnet_metadata_rules.every_metadata_ends_as_it_should`); Metadata is taken if and only if it is of a version that we know, has the hash of that version, fits into the database, has a name of at least 8 bytes, at least 1,024 bytes in all, and only text that the database takes (`proof bitmagnet_metadata_rules.saved_iff`); A hash is blocked if and only if the reason is that we don't want the torrent (`proof bitmagnet_metadata_rules.blocked_iff`); If metadata makes a hash blocked, it could be saved, and its name is too short, it is too small, or it has a wrong text (`proof bitmagnet_metadata_rules.a_blocked_hash_breaks_one_of_the_three_rules`); Another peer is asked if and only if this one gave no metadata with the right hash, or there was no room for it, or its address was busy (`proof bitmagnet_metadata_rules.asks_another_iff`); Whatever the peers give, and whenever the time is up, a lookup ends without a panic and as the specification says (`proof bitmagnet_metadata_rules.every_lookup_goes_as_it_should`); The specification allows exactly one way for each lookup, so it leaves nothing open (`proof bitmagnet_metadata_rules.a_lookup_has_one_way`); No peer is asked twice, and nobody gets a turn when the time is up. A peer whose address was busy has not been asked (`proof bitmagnet_metadata_rules.no_peer_is_asked_twice`); A peer is put back at most once, and only if it was busy (`proof bitmagnet_metadata_rules.no_peer_gets_a_third_turn`); If nothing came of it, there were all turns for which there was time. It is said if there was no room for what a peer sent, or else if one was busy in both of its turns (`proof bitmagnet_metadata_rules.without_metadata_all_have_had_their_turns`); If a torrent keeps the rules and one peer has it in a turn for which there is time, it is handed on, whatever the others do (`proof bitmagnet_metadata_rules.what_one_peer_has_is_saved`); That also holds for a peer that was busy at first and has the torrent in its second turn, if there is time for two turns of each peer (`proof bitmagnet_metadata_rules.what_a_busy_peer_has_is_saved`); A lookup blocks a hash only if a peer has sent its metadata, which could be saved and isn't wanted (`proof bitmagnet_metadata_rules.a_lookup_blocks_only_for_the_metadata`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-metainfo/src/admission.rs`: Reads the facts out of the metadata, and gives an `Admitted` only if the rules take them. The driver and the histories make metadata for each defect and at each limit. It adds up the sizes of the files without a check of its own. That is right only because the parser has refused an info whose files are too large together, with `Lengths` in `info.rs`, which `refuses_files_that_nobody_could_save` in `bitmagnet-metainfo/tests/parse.rs` holds
- **Refused:** L2: 25 in the same campaigns; L3: 4 in the same campaigns; 38 bugs planted in the code by [`planted/metadata-rules.toml`](spec/planted/metadata-rules.toml), when somebody starts them; 4 bugs planted in the code by [`planted/metadata-admission.toml`](spec/planted/metadata-admission.toml), when somebody starts them
- **About the controls:** CI plants bugs in the rules, translates them again, and Lean refuses the proofs. A test of the crate gives a wrong answer for each of them. Among them: a limit that is off by one, a reason more that blocks a hash, one attempt too many, and everything refused. The tests and drivers caught all 11 bugs in the code around the rules in [run 51916512275](https://github.com/dashed/bitmagnet/actions/runs/51916512275). A fixed sequence of lookups checks invalid paths and a name containing a zero byte.
- **Bounds:** The theorems have none for the crate. The model has one hash and up to three peers, the histories up to five hashes at once and four peers each. The rules also refuse a torrent whose files are too large together for the database. No real metadata gets there, since the parser refuses it before: `refuses_files_that_nobody_could_save` in `bitmagnet-metainfo/tests/parse.rs` holds that.
- **Missing:** Outside of the proof: reading the facts out of the metadata, which is in `admission.rs`, and the loop in `request_meta_info.rs` that asks the peers and passes on the reason that the rules give. In the theorems about a lookup that loop is written by hand in Lean. Both are only driven. The histories have no busy addresses. That the limiter's refusal means busy is held by its tests.
- **Architecture:** The crate is new, and the checks that were in the parser, the planner and the writer are gone.
- **Way to L5:** Aeneas translates the rules into Lean. Spock drives the real stage, requester and parser with metadata that has each defect, and Ephyra goes to the limits, one step to either side.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and each planted bug in the rules breaks a proof. A crawler that refuses everything fails the driver, the histories and the proofs.
- **Depends on:** crawler-metadata, metadata-exchange, [#229](https://github.com/dashed/bitmagnet/issues/229)

### torrent-two-names

A torrent with two info hashes is saved once, is not asked for again, and does not come back under one hash after it was blocked under the other.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/other_names.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/info_hash_triage.rs`, `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/blocked_torrents.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`deletions`](../../../bitmagnet-rs/.semguard/rules/deletions.dl); `\bsaved_under_other_hash\(` only in `bitmagnet-dht-crawler/src/info_hash_triage.rs`, `bitmagnet-dht-crawler/src/pg_torrent_triage_lookup.rs`; `\bDhtOtherNameBlocker::new\(` only in `bitmagnet-dht-crawler/src/downstream_composition.rs`; `\bmark_if_absent\(` only in `bitmagnet-dht-crawler/src/blocked_torrents.rs`, `bitmagnet-dht-crawler/src/cached_blocked_torrents.rs`, `bitmagnet-dht-crawler/src/other_names.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/torrent_two_names.spock`
- **Evidence:** `model torrent_two_names::*`, `driver torrent_two_names::*rust_crawler*`, `test save_pg::rights::a_second_mark_needs_no_delete_right`, `test save_pg::blocked::a_second_mark_waits_for_current_rows_and_filter`, `test save_pg::two_names::a_second_mark_preserves_a_row_saved_after_the_lookup`
- **Refused:** L2: 14 in the same campaigns; L3: 4 in the same campaigns; 3 bugs planted in the code by [`planted/two-names.toml`](spec/planted/two-names.toml), when somebody starts them
- **Bounds:** One or two torrents and one crawler in the model and driver. They treat the lookup and a second mark as one step. Separate PostgreSQL cases cover a row committed after the first lookup and changes while waiting for the filter. An independent writer can still add a row after the deciding read.
- **Missing:** Nothing for level 3. Two crawlers that save at the same time can still save a torrent under both of its hashes: the database has no rule against it, and no run tries it.
- **Architecture:** None.
- **Way to L3:** Spock drives the real triage, the real save and the real filter on PostgreSQL, with the model that also holds the Go crawler.
- **Done when:** The driver refuses the triage and the save as they were, and a save that blocks a torrent which is here.
- **Depends on:** crawler-save, deleted-while-saved

### deleted-while-saved

A torrent that somebody deletes and blocks while a crawler saves it doesn't come back, and costs the others of its batch nothing.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/pg_save.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/deletion.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** Go's deletion doesn't look again, and Go's crawler asks only before it saves. Beside them a blocked torrent can come back.
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/blocked_while_saving.spock`
- **Evidence:** `model blocked_while_saving::*`, `driver blocked_while_saving::*`
- **Refused:** L2: 16 in the same campaigns; L3: 4 in the same campaigns; 3 bugs planted in the code by [`planted/blocked-saves.toml`](spec/planted/blocked-saves.toml), when somebody starts them
- **Bounds:** One contested hash, two crawlers, two direct deletions and two faults in the model and driver. Each real save also has a different, uncontested torrent. The filter forgets on purpose, so a hash can leave it again after some thousand others.
- **Missing:** For level 4: whoever writes torrents with SQL of their own doesn't have to ask.
- **Architecture:** A value that only the question to the filter gives out, and that the save needs to commit.
- **Way to L4:** Spock drives the real writer and the real deletion on PostgreSQL, statement by statement.
- **Done when:** The driver refuses a save without the lock or without the question, and a deletion that doesn't look again.
- **Depends on:** crawler-save, blocked-stays-blocked

### crawler-metadata

Metadata is taken only if it has the hash that was asked for.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-metainfo/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-metainfo/src/verified.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`crawler-metadata`](../../../bitmagnet-rs/.semguard/rules/crawler-metadata.dl); `\bparse_info_bytes\(|\bParsedInfo \{` only in `bitmagnet-metainfo/src/lib.rs`
- **Ways around it:** none known
- **Now:** L4, L5. Proven for metadata of any length and any hash: it is taken if and only if its SHA-1 is that hash, or the first 20 bytes of its SHA-256 are. That goes for the comparison, and for the one function that calls it with the hash that was asked for. All of what was compared is decoded, and nothing else.
- **Evidence:** `harness bitmagnet_metainfo::proofs::*`, `harness bitmagnet_metainfo::verified::proofs::*`
- **Proven:** Whoever asks for a hash gets metadata to decode if and only if it has that hash, and for any other that the hash is wrong (`harness bitmagnet_metainfo::proofs::metadata_is_read_exactly_if_it_has_the_hash_that_was_asked_for`); The parser gets exactly the bytes that were compared, all of them (`harness bitmagnet_metainfo::proofs::the_metadata_that_was_compared_is_decoded`); The comparison takes metadata if and only if its SHA-1 is the hash that it is given, or the first 20 bytes of its SHA-256 are. The parser gets the same bytes, with their own digests (`harness bitmagnet_metainfo::verified::proofs::metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for`)
- **Refused:** 14 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** Any 20 and any 32 bytes stand for the two digests. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5. Assumed: `sha1` and `sha2` compute what they say, and nobody finds other metadata with the same digest. Outside of the proof: the sockets, what the parser makes of the bytes, and the estimate of the memory (see `peer-memory`).
- **Architecture:** Done: the comparison makes a value that nothing else can make, and the parser takes only that.
- **Way to L5:** Types for the ways around it, and Kani for the comparison.
- **Done when:** The harnesses run in CI, and so do 12 planted bugs. Each is refused: among them a comparison that is left out, one of a part of the hash, one with another hash than the one that was asked for, and one that takes nothing.
- **Depends on:** [#228](https://github.com/dashed/bitmagnet/issues/228), [#229](https://github.com/dashed/bitmagnet/issues/229), dht-decoder

### peer-memory

What all peers together have sent stays within one limit of memory until it is saved, and the requests never all wait for each other.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht-crawler/src/budget.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`peer-memory`](../../../bitmagnet-rs/.semguard/rules/peer-memory.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. A request takes its part of 1 GiB before it reads on, and before it decodes the info. The part belongs to the info and goes back when that is dropped. Kani proves the budget lock state machine (`State::take`, `State::forget`, and drop release) for every valid set of limits and arbitrary allocations, including two interleaved shares, guaranteeing exact accounting within the total limit and preventing two holders of the same kind from deadlocking in wait slots. The Rust drivers run the real budget against the model, with the peers, saving and time controlled by the driver. Six broken versions must be refused. What a decoded info needs is an estimate from its bytes.
- **Specification:** `docs/dev/rust-rewrite/spec/dht_memory_budget.spock`
- **Evidence:** `model dht_memory_budget::*`, `driver dht_memory_budget::*rust_budget*`, `harness bitmagnet_dht_crawler::budget::proofs::*`
- **Proven:** For every valid set of limits and arbitrary prior state, `State::take`, `State::forget`, and drop release enforce exact small/large ceilings, per-share limits, wait-slot ownership, and byte release (`harness bitmagnet_dht_crawler::budget::proofs::each_share_uses_only_the_room_left_for_it`); Two distinct shares starting from any valid allocation and interleaving takes, forgets, and drops keep `state.held == held[0] + held[1] <= all`, never let two holders of the same kind wait together, and restore zero on drop (`harness bitmagnet_dht_crawler::budget::proofs::two_shares_never_exceed_the_limit_or_deadlock_waiting`)
- **Refused:** L2: 15 in the same campaigns; L3: 6 in the same campaigns; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Kani planted-bug controls in `kani_controls.py` refuse off-by-one ceiling checks, double-charging a growing share, overwriting another holder's wait slot, clearing both wait slots on depart, and letting a second holder wait instead of returning `NoRoom`.
- **Bounds:** Kani proves `State::take`, `State::forget`, and drop release over all `usize` limits with `small <= share <= growing <= all` and `all <= usize::MAX - share`, plus two interleaved shares over two symbolic steps from any valid initial allocation. The Spock model has 4 requests and 5 units of memory, and the driver runs 700 random histories of the budget. The decoded-info estimate (`bitmagnet-metainfo/src/cost.rs`) is measured on 0.5 to 4 MB test infos and may be 256 KiB too low there. Counted is what a request holds, and not the one message that it reads at the moment, of up to 64 KiB. **Not counted either is what the writer copies:** a statement has up to 100 torrents, and the driver of the database copies its values twice. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5 on `budget.rs`'s allocation and wait-slot accounting. Outside the proofs: Tokio `Notify` wakeups in `Share::resize` (covered by the driver at level 3) and a formal proof for the decoded-info size estimate in `bitmagnet-metainfo/src/cost.rs`.
- **Architecture:** Done for `budget.rs`: `State::take` and `State::forget` decide all allocation and waiting rules without Tokio.
- **Way to L5:** Kani for `budget.rs`'s state machine (single-share arbitrary state and two-share interleaved transitions); Spock driver for async `Share::resize`.
- **Done when:** No two requests get the same room, for every sequence of calls and every limit, and two holders of the same kind cannot both wait.
- **Depends on:** crawler-metadata, [#38](https://github.com/dashed/bitmagnet/issues/38)

### identities

The ID of a node is never taken for the hash of a torrent, nor the other way round.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-dht/src/compact.rs`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Choke points:** `\bId20\b` only in tests; `NodeId::from_slice\(` only in `bitmagnet-dht/src/compact.rs`; `parse_node_id\(` only in `bitmagnet-dht/src/compact.rs`, `bitmagnet-dht/src/inbound.rs`
- **Ways around it:** none known
- **Now:** L4.
- **Evidence:** none that gives a level
- **Refused:** nothing yet
- **About the controls:** Six compile-time controls in `planted/identities.toml` swap `NodeId` and `InfoHash` in both directions across `AnnounceToken::issue`, `get_peers`, `find_node`, `DhtClient::get_peers`, inbound KRPC decoding, and peer-wire metadata requests; `rustc` refuses all six.
- **Missing:** Nothing for level 4.
- **Architecture:** Done: replaced `Id20` with `NodeId` and `bitmagnet_model::InfoHash`, keeping raw wire decoding in `compact.rs`.
- **Way to L4:** Distinct Rust newtypes (`NodeId` and `InfoHash`) enforced by the compiler, plus `[guarantee.only_in]` rules banning `Id20` and confining raw `NodeId::from_slice` parsing to `compact.rs`, and compile-time refusal controls in `planted/identities.toml`.
- **Done when:** No function of the crawler takes an `Id20`.
- **Depends on:** [#58](https://github.com/dashed/bitmagnet/issues/58)

## Queue

### queue-one-owner

Each job settles once, whoever fails, disconnects or dies, with Go beside it, through the handoff and back. A job past its deadline fails for good.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/claim.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** Semguard's rule [`queue-one-owner`](../../../bitmagnet-rs/.semguard/rules/queue-one-owner.dl); `(?s)queue_jobs\b.*SKIP LOCKED|SKIP LOCKED.*queue_jobs\b` only in `bitmagnet-queue/src/claim.rs`, `bitmagnet-queue/src/purge.rs`; `UPDATE (public\.)?queue_jobs` only in `bitmagnet-queue/src/claim.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4.
- **Specification:** `docs/dev/rust-rewrite/spec/both_workers.spock`, `docs/dev/rust-rewrite/spec/queue_ownership.spock`, `docs/dev/rust-rewrite/spec/queue_standby.spock`, `docs/dev/rust-rewrite/spec/expired_jobs.spock`
- **Evidence:** `model both_workers::*`, `model queue_ownership::*`, `model queue_standby::*`, `model expired_jobs::*`, `driver both_workers::*`, `driver expired_jobs::*`
- **Evidence from elsewhere:** `driver queue_standby::*`: Here Go's own server stands by, to which the handoff gives the queue back. It runs no Rust
- **Refused:** L2: 15 in the same campaigns; L3: 9 in the same campaigns
- **Bounds:** Up to three jobs in the model, 100 histories with both real programs, and 50 with deadlines.
- **Missing:** A job whose process dies is not counted as tried.
- **Architecture:** Done: all five claim statements share `claim_select_sql!` in `claim.rs`, and `Held`/`Claimed` refuse a second settle at compile time.
- **Way to L4:** One claim macro in `claim.rs`, `ClaimSql` gated to `claim.rs`, and linear `Held`/`Claimed` consumed by settlement.
- **Done when:** `SKIP LOCKED` on jobs is left in one file, and a second settle does not compile.
- **Depends on:** [#53](https://github.com/dashed/bitmagnet/issues/53)

### queue-covers-change

At commit, each payload requested by `ensure_process_torrent_jobs` has a waiting job. A worker that processes it reads after the commit.

- **Owner:** `migrations/00045_ensure_process_torrent_jobs_beside_a_claim.sql`, `bitmagnet-rs/crates/bitmagnet-queue/src/producer_pg.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-importer`, `bitmagnet-processor`
- **Choke points:** `ensure_process_torrent_jobs\(` only in `bitmagnet-queue/src/producer_pg.rs`; `ensure_jobs_beside_claim\(` only in `bitmagnet-queue/src/claim.rs`; `ensure_jobs_due_now\(` only in `bitmagnet-queue/src/producer_pg.rs`, `bitmagnet-service/src/changes/reprocess.rs`; `(?i)insert\s+into\s+(public\.)?queue_jobs` only in `bitmagnet-queue/src/producer_pg.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. The crawlers and importers of Go and Rust call `ensure_process_torrent_jobs` when they save torrents, and the batch job calls it too. When the `process_torrent` worker splits a job it passes the fingerprint of the job it holds, so a child with the same fingerprint gets a different waiting job ([#356](https://github.com/dashed/bitmagnet/pull/356)). Only the JSON API asks for `due_now`, when a user reprocesses individual torrents ([#36](https://github.com/dashed/bitmagnet/issues/36)). Each job is then pending with its tries restored and due by the requested time. Kani proves the executed Rust producer decisions in `producer_pg.rs` (SQL mode dispatch for `AfterCommit`/`BesideClaim`/`DueNow`, zero-delay enforcement for `due_now`, microsecond-only `PgInterval` projection without truncation or days/months, pending/seven-day/signed-retry validation, strict microsecond slot ordering with overflow refusal, and `BatchInsert` classification and row-count bounds), backed by 8 Kani controls in `kani_controls.py`. Lean (`EnsureJob.lean`, verified under pinned `slean`) proves coverage, ordinary retry preservation, `due_now` turn rules, running-row non-suppression, normal-vs-`due_now` races, and refusal/rollback at the 100-copy and 1,000-round limits. The residual PL/pgSQL locking loop in migration 45 stays below L5 (explicitly listed under `unproven`) and is verified at L2/L3 by Lean, Spock drivers, 3,000-queue Ephyra conformance, and 23 SQL controls in `planted/ensure-job.toml`. The list of writers is in `every-change-asks`.
- **Specification:** `docs/dev/rust-rewrite/spec/ensure_job.spock`, `docs/dev/rust-rewrite/spec/job_splits.spock`, `docs/dev/rust-rewrite/spec/job_due_now.spock`, `bitmagnet-lean/Bitmagnet/Queue/EnsureJob.lean`
- **Evidence:** `model ensure_job::*`, `driver ensure_job::*`, `model job_splits::*`, `driver job_splits::*`, `model job_due_now::*`, `driver job_due_now::*`, `theorem Bitmagnet.Queue.EnsureJob.*`, `generated ensure_job`, `harness bitmagnet_queue::producer_pg::proofs::*`
- **Proven:** Normal producers call `ensure_process_torrent_jobs` without `due_now` or `claimed_fingerprint`, splits beside a claim pass `claimed_fingerprint => $6::text` without `due_now`, and user immediate runs pass `due_now => true` without `claimed_fingerprint`. (`harness bitmagnet_queue::producer_pg::proofs::ensure_mode_sql_matches_due_now_and_claimed_fingerprint_contract`); `ensure_jobs_due_now` refuses any batch containing a nonzero delay before executing SQL and accepts every all-zero-delay batch. (`harness bitmagnet_queue::producer_pg::proofs::due_now_refuses_any_nonzero_delay_and_accepts_all_zero_delays`); `duration_interval` refuses sub-microsecond truncation and `i64::MAX` microsecond overflow, and emits microsecond-only `PgInterval` values with zero months and days for Go-worker compatibility. (`harness bitmagnet_queue::producer_pg::proofs::duration_interval_is_exact_microseconds_without_days_months_or_truncation`); Producer metadata validation enforces pending status, seven-day archival duration, and signed `i32` retry bounds, while `slot_offset_micros` strictly orders consecutive slots with equal delay and fails closed on overflow. (`harness bitmagnet_queue::producer_pg::proofs::job_metadata_and_slot_run_after_preserve_order_and_invariants`); `BatchInsert` accepts only `process_torrent` children (priority 4 or 10) and a single final `process_torrent_batch` continuation (priority 0) with `max_retries == 2`, and bounds PostgreSQL's reported inserted count by the exact planned count without overflow. (`harness bitmagnet_queue::producer_pg::proofs::batch_insert_classification_and_added_count_are_exact`)
- **Not proven:** `migrations/00045_ensure_process_torrent_jobs_beside_a_claim.sql`: Residual PL/pgSQL `ensure_process_torrent_jobs` locking loop (`ON CONFLICT DO NOTHING`, `FOR SHARE`/`FOR UPDATE SKIP LOCKED`, `due_now` reset, `claimed_fingerprint` exclusion, and 100-copy/1,000-round limits) kept below L5; proven at L2 in `Bitmagnet.Queue.EnsureJob` and verified at L3 by `driver ensure_job::*`, `driver job_due_now::*`, `driver job_splits::*`, `generated ensure_job`, and 23 SQL controls in `planted/ensure-job.toml`.
- **Assumed:** PostgreSQL executes `ensure_process_torrent_jobs` (migration 45) in the caller's `READ COMMITTED` transaction, holding `FOR SHARE`/`FOR UPDATE` row locks until commit, rejecting exhausted 100-copy/1,000-round limits with rollback, and keeping ordinary retry turns untouched unless `due_now` is true (`bitmagnet-rs/crates/bitmagnet-queue/src/producer_pg.rs::ensure_jobs_after_commit`, watched by `driver ensure_job::real_ensure_job`, `generated ensure_job`, `planted/ensure-job.toml: the look gives its lock back at once`, `planted/ensure-job.toml: a job that runs is enough`, `planted/ensure-job.toml: at the limit of copies, the call succeeds and adds nothing`, `planted/ensure-job.toml: at the limit of rounds, the call succeeds and adds nothing`); User immediate runs invoke `ensure_jobs_due_now` (`due_now => true`) to reset waiting rows to pending with zero retries while preserving earlier `run_after` and better `priority`, and normal producers never set `due_now` (`bitmagnet-rs/crates/bitmagnet-queue/src/producer_pg.rs::ensure_jobs_due_now`, watched by `driver job_due_now::real_due_now`, `planted/job-due-now.toml: a user's call does not ask for a job that is due`, `planted/job-due-now.toml: the crawler's call makes the job due`, `planted/ensure-job.toml: every call gives a job a new turn, also the crawler's`); Split children pass the held claim's `claimed_fingerprint` via `ensure_jobs_beside_claim` before settling the parent job so a worker's own lock cannot satisfy a split child (`bitmagnet-rs/crates/bitmagnet-queue/src/producer_pg.rs::ensure_jobs_beside_claim`, watched by `driver job_splits::real_splits`, `driver job_splits::a_real_split_into_the_same_job`, `planted/splits.toml: a job takes itself for the new one, which is identical`)
- **Refused:** L2: 14 in the same campaigns; L3: 11 in the same campaigns; 8 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 19 bugs planted in the code by [`planted/ensure-job.toml`](spec/planted/ensure-job.toml), when somebody starts them; 2 bugs planted in the code by [`planted/job-due-now.toml`](spec/planted/job-due-now.toml), when somebody starts them
- **About the controls:** 8 Kani controls in `kani_controls.py` (`PRODUCER`) mutate `EnsureMode` SQL routing, `reject_due_now_delays`, `duration_interval`, `validate_pending_and_archival`, `slot_offset_micros`, and `checked_batch_added` in `producer_pg.rs`; 23 SQL controls in `planted/ensure-job.toml` and 3 Rust/driver controls in `planted/job-due-now.toml` verify the PL/pgSQL function and PostgreSQL boundary.
- **Bounds:** The Lean safety, refusal/rollback, running-row, normal-vs-due-now race, and 100-copy/1,000-round limit theorems cover arbitrary finite runs. The Spock progress model has two torrents, two callers, three calls, one give-back, one rollback and one worker failure, with weakly fair caller and worker steps. The driver takes 60 runs in each of five setups. The Lean-vs-PostgreSQL comparison generates 3,000 isolated calls. For a job replaced by others, 80, 40 and 4 runs of two real workers beside the crawler with up to three jobs. For `due_now`, one torrent, two users and the crawler. Kani proves `producer_pg.rs` across all three `EnsureMode` SQL routes, batches up to 3 jobs with arbitrary `Duration` delays, all 0..1,000 sub-microsecond remainders at boundary microsecond and second scales through `i64::MAX`, all `QueueJobStatus`/`u32` retry/`usize` slot/`i64` delay values, and all batch job classifications and row-count bounds. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** The residual PL/pgSQL locking loop in `migrations/00045_ensure_process_torrent_jobs_beside_a_claim.sql` is kept below L5 until formally verified directly on PostgreSQL's executed SQL (covered at L2 by `EnsureJob.lean` and at L3 by Spock drivers, `generated ensure_job`, and `planted/ensure-job.toml`). The theorems assume jobs have no deadline. At commit the rule supplies a waiting job; an eventual read also needs worker progress and a job that avoids permanent failure. The generated comparison uses distinct due times within each payload; tied due times are checked by `due_now::a_user_makes_one_of_two_tied_copies_due`.
- **Architecture:** Keep the locking choice in PostgreSQL (`migrations/00045_ensure_process_torrent_jobs_beside_a_claim.sql`) without duplicating a second unexecuted copy in Rust: `INSERT .. ON CONFLICT` and `FOR SHARE`/`FOR UPDATE SKIP LOCKED` depend on row locks held until commit, and Go callers share the same function. Keep all Rust-side producer policy decisions in `producer_pg.rs` proven at L5 by Kani.
- **Way to L5:** Zero-stub Kani proofs and controls on `producer_pg.rs` paired with unbounded Lean 4 proofs (`EnsureJob.lean`), Spock models and PostgreSQL drivers (`ensure_job.spock`, `job_due_now.spock`, `job_splits.spock`), and Ephyra comparison against PostgreSQL.
- **Done when:** All five `producer_pg::proofs` harnesses and all eight `PRODUCER` Kani controls pass in CI, all `Bitmagnet.Queue.EnsureJob.*` theorems pass under pinned `slean`, and each planted SQL/Rust bug is refused by Kani, the drivers, the comparison, or a PostgreSQL test.

### every-change-asks

Every program that changes a torrent calls `ensure_process_torrent_jobs` in the same transaction.

- **Owner:** `migrations/00045_ensure_process_torrent_jobs_beside_a_claim.sql`, `bitmagnet-rs/crates/bitmagnet-db/src/changed.rs`, `bitmagnet-rs/crates/bitmagnet-db/src/write.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/cover.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/producer_pg.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-importer`
- **Choke points:** Semguard's rule [`every-change-asks`](../../../bitmagnet-rs/.semguard/rules/every-change-asks.dl); `INSERT INTO (public\.)?queue_jobs` only in `bitmagnet-queue/src/producer_pg.rs`; `(?i)\b(INSERT\s+INTO|UPDATE|MERGE\s+INTO|COPY)[\s\\]+(ONLY[\s\\]+)?(public\.)?[\\"]*(torrents|torrent_hints|torrent_files)\b` only in `bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-importer/src/rows.rs`; `(?i)\b(INSERT\s+INTO|UPDATE|MERGE\s+INTO|COPY)[\s\\]+(ONLY[\s\\]+)?(public\.)?[\\"]*torrents_torrent_sources\b` only in `bitmagnet-dht-crawler/src/pg_source_batch_writer.rs`, `bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`, `bitmagnet-importer/src/rows.rs`; `(?i)\b(INSERT\s+INTO|UPDATE|MERGE\s+INTO|COPY)[\s\\]+(ONLY[\s\\]+)?(public\.)?[\\"]*\{` only in tests
- **Ways around it:** Go's optional live check (`live_checker.go`, active only while pre-DROP repair is enabled) clears a mismatched `files_data` to `NULL` without a job so the temporary empty blob is not classified; a crash or pause before Go's blob migration runs leaves `files_data = NULL` until the migration commits the repaired blob together with its `process_torrent` job. Retiring Go's app or enabling `DropCompatibleReads` ends that window. A reprocess, from the command line or the web UI, changes no torrent, but inserts its batch job itself.
- **Now:** L3. Go's crawler, importer ([#117](https://github.com/dashed/bitmagnet/pull/117)), extension backfill and blob migration do, and so do Rust's crawler ([#89](https://github.com/dashed/bitmagnet/pull/89)) and our own importer. [The list of all writers](torrent-writers.md) says what each changes, and in which transaction. A test counts the places in Go that can write, and the patterns here find those in Rust, so a new one is noticed. For each writer, a test lets the job fail and checks that its changes roll back; Go's blob migration also traces live repair clearing through interruption, restart, retry, unchanged replay and negative controls. The Rust importer also retries the same file and checks that the new job names only the changed torrents. The Rust importer uses `Write` and `Changed`. The crawler asks for its own jobs. Starting with the collected keys, Kani checks how `AfterCommit` divides up to three hashes among jobs. Each byte stays in order for any nonzero group size. The proof ends before job construction. Tests on PostgreSQL check overlapping changes, an existing retry and rollback. New counts of seeders and leechers ask for no job on purpose: the built-in workflow doesn't look at them, and each scrape would add a job. So a content row shows the counts of its last processing, as with Go. A workflow of one's own could look at them.
- **Evidence:** `test ensure_job::cover::*`, `harness bitmagnet_queue::cover::proofs::every_group_has_its_part_of_the_changes`
- **Refused:** 3 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 5 bugs planted in the code by [`planted/lock-order.toml`](spec/planted/lock-order.toml), when somebody starts them
- **About the controls:** Kani notices a missing group, jobs of the wrong size and a lost byte. PostgreSQL tests notice an omitted change, an omitted job and a statement that names no torrent. An ordinary change must also leave a retry alone. The test notices if it asks for new tries as a user would.
- **Missing:** Roles that can't insert into `queue_jobs`: `ensure_process_torrent_jobs` runs with the rights of its caller, so that takes a function around it that runs with those of its owner, as the batch job has one.
- **Architecture:** Each writer calls the function in the transaction that makes its change, and none inserts jobs by itself.
- **Way to L4:** A test for each writer that fails if the call is left out. Then rights in the database, so that there is no other way.
- **Done when:** `INSERT INTO queue_jobs` is left in one file of the workspace, and each writer is refused if it leaves the call out.
- **Depends on:** queue-covers-change

### worker-keeps-torrents

Splitting, a retry, a crash or a lost reply never loses a torrent of a job.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-processor/src/worker.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. Kani proves the worker's stop/abstention classification (`plan_stop`, `AbstainReason::lasts`, `commit_stop`) preserves unknown commits, retries transient/cancelled sole jobs, never permanently excludes non-resolver reasons, and accounts for every torrent via `Job::stopped` (whose unbounded plan rules are proven in Lean under `job-plan`).
- **Specification:** `docs/dev/rust-rewrite/spec/sole_settlement.spock`, `docs/dev/rust-rewrite/spec/lost_replies.spock`
- **Evidence:** `model sole_settlement::*`, `model lost_replies::*`, `driver lost_replies::*`, `trace sole_settlement/*`, `harness bitmagnet_processor::worker::proofs::*`
- **Runs too, and counts for no level:** `test worker_pg::committed_effects::*`
- **Proven:** Transient plan errors and sole-worker cancellations always retry, resolver failures abstain as NotNow, and per-torrent refusals keep their torrent list. (`harness bitmagnet_processor::worker::proofs::plan_stop_never_refuses_transient_or_sole_cancellation`); Only a sole worker's resolver failure permanently excludes a job; no transient, payload, filter, or limit reason ever does. (`harness bitmagnet_processor::worker::proofs::abstain_reason_lasts_only_for_sole_resolver`); An unknown commit always retries every torrent in the parent job, and no stopped job ever marks a torrent saved, deleted, or gone. (`harness bitmagnet_processor::worker::proofs::unknown_commit_and_worker_stops_never_lose_torrents`)
- **Refused:** L2: 16 in the same campaigns; L3: 24 in the same campaigns; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Five Kani controls in `kani_controls.py` (`WORKER_STOP`) mutate `plan_stop`, `AbstainReason::lasts`, and `commit_stop` in `worker.rs`; all five are refuted for the predicted assertion.
- **Bounds:** Spock models check up to three torrents and two crashes or three faults. Kani proves `plan_stop` and `AbstainReason::lasts` over all combinations of error flags, reasons, and consumers, and proves `commit_stop` and `plan_stop` composed with `Job::stopped` for 1-2 torrents.
- **Missing:** Async PostgreSQL reads/writes and connection failures in `worker.rs` remain verified by `driver lost_replies::*`, `trace sole_settlement/*`, and `worker_pg::committed_effects::*`.
- **Architecture:** Done: the worker asks `bitmagnet-job-plan`, and Kani proves its stop/abstention classification and unknown-commit handling.
- **Way to L5:** Zero-stub Kani proofs and controls on `worker.rs` stop/abstention classification composed with `bitmagnet-job-plan`.
- **Done when:** The worker's stop/abstention mapping and unknown-commit handling are proven, and drivers and recorded runs keep to the model.
- **Depends on:** [#34](https://github.com/dashed/bitmagnet/issues/34), [#52](https://github.com/dashed/bitmagnet/issues/52)

### job-plan

Each torrent of a job is saved, deleted, gone or in exactly one job that follows, or the job itself stays in the queue or has failed. Splitting a job ends.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-job-plan/src/lib.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** `JobVerdict::(Complete|Split)\b` only in `bitmagnet-queue/src/claim.rs`, `bitmagnet-queue/src/plan_verdict.rs`
- **Ways around it:** none known
- **Now:** L4, L5, L6. Proven at L5 and L6 for every list of torrents, everything that the worker can have seen of them, and every reason to write nothing: child groups preserve first-occurrence order, duplicate occurrences coalesce by identity without concealing distinct torrents, singletons/repeated-identical hashes/all-refused/invalid payloads terminate as `Failed`, whole-job retries stay separate from splitting, and the translated crate refines an independent multi-step deterministic split-queue specification with global well-founded termination (`≤ 2 * n - 1` steps for `n ≥ 1`, `≤ 1` for `n = 0`).
- **Specification:** `bitmagnet-proofs/JobPlan/Spec.lean`
- **Evidence:** `proof bitmagnet_job_plan.*`, `refinement bitmagnet_job_plan.*`
- **Proven:** After a write each name in the job has one fate. It is saved, deleted or gone exactly if the worker saw that, and any other is in exactly one job that follows, or in the job itself (`proof bitmagnet_job_plan.nothing_is_lost_after_a_write`); If nothing was written, no torrent counts as saved, deleted or gone. Each is in exactly one job that follows, stays in the job, or has failed with it (`proof bitmagnet_job_plan.nothing_is_lost_without_a_write`); A torrent of which the worker says nothing runs again (`proof bitmagnet_job_plan.what_nobody_mentions_is_not_done`); A job that is done leaves no torrent behind (`proof bitmagnet_job_plan.done_leaves_nothing`); A job of n torrents is split at most n - 1 times in a row (`proof bitmagnet_job_plan.splitting_ends`); Recursive deterministic splitting strictly decreases distinct-torrent cardinality and is well-founded (`proof bitmagnet_job_plan.splitting_is_well_founded`); Deterministic splits preserve first-occurrence order within every child group and coalesce duplicate occurrences to identical fates (`proof bitmagnet_job_plan.split_preserves_order_and_coalescing`); Empty, singleton, and repeated-identical-hash jobs fail terminally without splitting on any sole-worker refusal (`proof bitmagnet_job_plan.singleton_and_repeated_hashes_fail_without_splitting`); All-refused jobs fail terminally without splitting under a sole consumer (`proof bitmagnet_job_plan.all_refused_fails_without_splitting`); Mixed refusals split deterministically into two strictly smaller non-empty children `[Refused, Rest]` preserving order, priority, and options (`proof bitmagnet_job_plan.mixed_refusal_splits_into_refused_and_rest`); Whole-job transient, unknown-commit, `NotNow`, and shared-consumer stops stay in parent and never split or fail for good (`proof bitmagnet_job_plan.whole_job_stops_never_split`); `Job::new`, `torrents`, `after_write`, `stopped`, and `Child::{workflow, priority, pause}` functionally refine `Bitmagnet.JobPlan` and `absChildPolicy` on all inputs (`refinement bitmagnet_job_plan.job_plan_refines_spec`); Multi-step deterministic splitting driven by `bitmagnet_job_plan` simulates `AbsSplitStep`, reflecting global well-founded termination (`≤ 2 * n - 1` steps for `n ≥ 1`, `≤ 1` for `n = 0`), distinct-torrent conservation, and option/priority preservation (`refinement bitmagnet_job_plan.deterministic_split_refines_spec`)
- **Assumed:** The processor adapter serializes each `Child` with the parent's `classifier_flags`, `classify_mode`, resolved or named workflow, priority, and pause (`bitmagnet-rs/crates/bitmagnet-processor/src/writer_plan.rs::job_of`, watched by `planted/job-plan.toml: a child job drops the classifier flags of its parent`); The processor refuses duplicate conflicting per-torrent observations before calling `Job::after_write` (`bitmagnet-rs/crates/bitmagnet-processor/src/writer_plan.rs::WriterPlan`, watched by `planted/job-plan.toml: of two answers about a torrent, the worker takes the later one`)
- **Refused:** 19 bugs planted in the code by [`planted/job-plan.toml`](spec/planted/job-plan.toml), when somebody starts them
- **About the controls:** CI plants 19 Rust mutations in `bitmagnet-job-plan` (`planted/job-plan.toml`), re-translates via Charon/Aeneas, and verifies that pinned `slean` refuses the predicted L5 promises and L6 refinement theorems (`job_plan_refines_spec`, `deterministic_split_refines_spec`) while exhaustive Rust tests catch every mutation; two additional adapter mutations in `writer_plan.rs` verify duplicate-answer rejection and `classifier_flags` preservation in `job_of`, and offline Ephyra + live parity (`job_parity`, `worker_pg::committed_effects`) verify self-reproducing split, omitted group, changed child flag, and interrupted-split controls.
- **Bounds:** None for the number of torrents. It is about the Rust code as Charon and Aeneas translate it, and both are trusted. A job for torrents that had changed since they were read can have as many torrents as the job before it, so its progress depends on concurrent writes stopping and is outside the split termination proofs.
- **Missing:** Nothing for level 6 on `bitmagnet-job-plan`. Assumed outside the translated crate: the worker reports true per-torrent observations (`worker-keeps-torrents` and `delete-jobs`), `writer_plan.rs::job_of` serializes `Child` and opaque `ProcessTorrentParams` faithfully, and `plan_verdict.rs::verdict_of` translates `Plan` to `JobVerdict`.
- **Architecture:** Done: five functions in the worker decided this, each for one case. Now one crate without I/O does, proven at L5 and refined at L6, and the queue takes its answer.
- **Way to L6:** Aeneas and pinned slean (L5 promises and L6 functional + multi-step split-queue transition-system refinement), for every size.
- **Done when:** The L5 promises and L6 refinement theorems are proven in CI under pinned slean, and each planted bug in `planted/job-plan.toml` is refused.
- **Depends on:** [#247](https://github.com/dashed/bitmagnet/issues/247), [#248](https://github.com/dashed/bitmagnet/issues/248)

### worker-loop

A worker outlives errors of the database, waits before it polls again, takes nothing after a stop, and stops in time.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/worker.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** Semguard's rule [`worker-loop`](../../../bitmagnet-rs/.semguard/rules/worker-loop.dl); `\brun_once\(` only in `bitmagnet-processor/src/worker.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4.
- **Specification:** `docs/dev/rust-rewrite/spec/queue_worker.spock`, `docs/dev/rust-rewrite/spec/worker_loop/WorkerLoop.tla`
- **Evidence:** `model queue_worker::*`, `chart worker_loop/*`, `driver queue_worker::*`
- **Runs too, and counts for no level:** `generated worker_loop`, `test worker_pg::worker_loop::*`
- **Refused:** L2: 12 in the same campaigns; L3: 4 in the same campaigns
- **Bounds:** What the loop itself does is modelled, driven and tested, not proven: two jobs, up to six stops and four errors in the model, 11 runs with the real batch worker and 16 with the real `process_torrent` worker.
- **Missing:** A proof about the loop's own code. A claim that the database never answers holds the batch worker until a stop, and nothing notices, as it has no health check.
- **Architecture:** None.
- **Way to L4:** None beyond this.
- **Done when:** It holds now: a worker with a loop of its own does not compile, as it can't claim.
- **Depends on:** [#53](https://github.com/dashed/bitmagnet/issues/53)

### refused-settles

A job that PostgreSQL doesn't let the `process_torrent` worker settle holds up no other, and is done once the cause is repaired.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/worker.rs`, `bitmagnet-rs/crates/bitmagnet-processor/src/worker.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/refused_settles.spock`
- **Evidence:** `model refused_settles::*`, `driver refused_settles::*`, `test worker_pg::refused_settles::*`
- **Refused:** L2: 3 in the same campaigns; L3: 3 in the same campaigns; 4 bugs planted in the code by [`planted/refused-settles.toml`](spec/planted/refused-settles.toml), when somebody starts them
- **Bounds:** Two jobs that can't be settled, one that can, and one worker, in the model and in 70 runs of the real one. The driver takes single polls. That the loop doesn't pause between them is only tested, and so is a server that is in trouble itself.
- **Missing:** Nothing for level 3. The worker leaves at most 1,024 jobs alone, for ten minutes each. If more of them come first, the others wait. The batch worker takes such a job again and again, as its claim can't skip one, and so does Go.
- **Architecture:** None.
- **Way to L3:** None beyond this.
- **Done when:** It holds now: the driver agrees with the model, and refuses a worker that forgets the job at once, leaves it alone for ever, or gives it up.
- **Depends on:** worker-loop, queue-one-owner

### batch-plan

A batch plans each torrent that it selects exactly once, and ends.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-batch-plan/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/batch.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** Semguard's rule [`batch-plan`](../../../bitmagnet-rs/.semguard/rules/batch-plan.dl)
- **Ways around it:** none known
- **Now:** L1, L3, L5. The planner turns the decisions about a page into jobs, and CI compares it with the definition in Lean, call by call. The decisions are in the crate `bitmagnet-batch-plan`. CI checks theorems about its translation, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md#the-batch-planner). They rest on Charon and Aeneas, which nothing proves. The theorems about the definition give no level 2, because nothing in CI shows that they refuse a mistake in it.
- **Specification:** `bitmagnet-lean/Bitmagnet/Queue/BatchPlan.lean`, `bitmagnet-lean/Bitmagnet/Queue/BatchPlanner.lean`, `bitmagnet-proofs/BatchPlan/Spec.lean`
- **Evidence:** `proof bitmagnet_batch_plan.*`, `theorem Bitmagnet.Queue.batch_*`, `theorem Bitmagnet.Queue.chunk_*`, `generated batch_planner`, `generated batch_runs`
- **Proven:** Page after page, a chunk does what the definition in Lean does, from any state and without a panic (`proof bitmagnet_batch_plan.every_history`); A page is taken if and only if it has no more torrents than were asked for, and they ascend from the last one (`proof bitmagnet_batch_plan.page_is_taken_iff`); The torrents of a page that is taken become one plan, as they are and at the right priority, and the chunk goes on after the last one (`proof bitmagnet_batch_plan.page_becomes_one_plan`); A chunk ends, for every page size and chunk size and whatever the database answers (`proof bitmagnet_batch_plan.chunk_ends`); For sizes above 0, no torrent is planned twice in a chunk, and none from before it (`proof bitmagnet_batch_plan.chunk_ascends`); For sizes above 0, a chunk has at most a chunk and a page of torrents, less one (`proof bitmagnet_batch_plan.chunk_is_bounded`); For sizes above 0, the next chunk starts right after the last torrent of this one (`proof bitmagnet_batch_plan.next_chunk_starts_after_the_last_torrent`); For sizes above 0 and a selection that doesn't change, the batch ends, and its plans have each torrent once and in order (`proof bitmagnet_batch_plan.batch_goes_through`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-queue/src/batch.rs`: It turns each plan into a job, with its JSON, and adds the job for the next chunk. CI compares it with the definition in Lean, call by call.
- **Refused:** 22 bugs planted in the code by [`planted/batch-plan.toml`](spec/planted/batch-plan.toml), when somebody starts them; 16 bugs planted in the code by [`planted/batch-planner.toml`](spec/planted/batch-planner.toml), when somebody starts them
- **About the controls:** CI plants bugs in the crate, translates it again, and Lean refuses the proofs. For most of them it does so only because the proof no longer fits the changed code, see [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md#planted-bugs-in-the-batch-planner). So a test has to notice each of them too.
- **Bounds:** The theorems have none, but some of them need a page size and a chunk size above 0. The comparison runs 20,000 generated cases.
- **Missing:** Outside of the proof: the JSON of a job, the job for the next chunk, and the loop of the handler with the database in it. The comparison and the driver of the real worker cover them.
- **Architecture:** Done: the decisions are a crate of their own without dependencies, `bitmagnet-batch-plan`. The planner only turns its answers into jobs.
- **Way to L5:** Aeneas on that crate. Then a theorem that it does what the definition does, page after page.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, the translation is made again and compared there, and planted bugs in the crate each break a proof.
- **Depends on:** dht-routing-tree

### batch-jobs

After a batch is requested, a job reads every torrent that it selects, also if equal jobs wait or run.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/batch_pg.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L1, L2, L3. The Rust worker adds the jobs in the transaction that settles the batch job, so either all of it is there or nothing. If PostgreSQL refuses a job, that counts as a try. Go adds them in a transaction of their own, which commits before that, and `jobs_commit_first` is about that.
- **Specification:** `docs/dev/rust-rewrite/spec/batch_queue.spock`
- **Evidence:** `model batch_queue::*`, `driver batch_queue::*`
- **Evidence from elsewhere:** `test worker_pg::batch_restart::a_settled_page_survives_a_restart`: The test starts the batch worker, which selects pages through select_process_torrent_batch_page. The commit observer checks the parent and the jobs of each chunk. Each page handler reads the versions of its own torrents.
- **Runs too, and counts for no level:** `test queue_pg::batch_settles::*`
- **Refused:** L2: 6 in the same campaigns; L3: 4 in the same campaigns
- **Bounds:** Two batches of a few pages. 12 histories for each driver setup. One fixed pair compares the same four pages with and without a restart after the first commit. No check would notice if a next chunk that already runs got a second job: one batch worker can't get there, and with two it would cost extra work, at worst the rest of the batch once more, and lose nothing.
- **Missing:** A batch job that fails on each of its tries drops its chunk and the later ones. It ends as failed, where the metrics show it.
- **Architecture:** None. The batch uses the queue's shared function, in Go too.
- **Way to L3:** It is there. The driver runs the real worker with the rights of its own role.
- **Done when:** `known_limit_a_running_job_is_enough` is gone from campaigns.txt, which it is.
- **Depends on:** queue-covers-change, [#32](https://github.com/dashed/bitmagnet/issues/32)

### worker-rights

Each queue worker does its work with the rights that are listed for it, and no others.

- **Owner:** `testdata/roles/process_torrent_batch.sql`, `testdata/roles/process_torrent.sql`, `testdata/roles/dht_crawler.sql`, `testdata/roles/dht_crawler_blob_only.sql`, `testdata/roles/api_import.sql`, `testdata/roles/api_changes.sql`, `migrations/00047_process_torrent_batch_settlement_retry_transitions.sql`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L3.
- **Evidence:** `test worker_pg::rights::*`, `test queue_pg::rights::*`
- **Evidence from elsewhere:** `driver batch_queue::batch_worker*`: The real batch worker runs with the role from the file; `driver queue_worker::*_worker*`: Both real workers run with their roles from the files; `driver both_workers::*`: The real `process_torrent` worker runs beside Go's with the role from the file; `driver same_torrent::both_workers_on_one_torrent`: The real `process_torrent` worker writes a torrent with the role from the file; `driver stale_results::two_rust_workers*`: Two real `process_torrent` workers write with the role from the file; `driver lost_replies::real_worker*`: The real `process_torrent` worker writes with the role from the file, also after a lost reply; `driver delete_jobs::*`: The real `process_torrent` worker deletes torrents with the role from the file
- **Runs too, and counts for no level:** `test worker_pg::lost_replies::each_commit_can_fail_or_go_unheard`, `test worker_pg::start::*`
- **Refused:** 8 bugs planted in the code by [`planted/worker-rights.toml`](spec/planted/worker-rights.toml), when somebody starts them
- **About the controls:** Each right taken from its role, one at a time: `queue_pg::rights` does that for the batch worker's functions, and `worker_pg::rights` for the statements that the real `process_torrent` worker sends (explicitly witnessing `DELETE FROM torrent_contents` and both `INSERT` and `UPDATE` on `bloom_filters`, plus exact expected-vs-effective PostgreSQL grant comparison). `queue_pg::rights` checks exact effective grants, `SECURITY DEFINER` ownership/`search_path`/`PUBLIC` revocations, parameter confinement on `process_torrent_batch_enqueue_plan`/`select_page`/`status_counts`/`queue_delete_overdue_jobs`, legal and rejected retry transitions through the batch settlement capabilities as the real batch worker role (leaving rejected rows unchanged on independent read-back), and real ordinary producer (`dht_crawler.sql`, `dht_crawler_blob_only.sql`, `api_import.sql`), authorized due-now (`api_changes.sql`), and read-only (`bitmagnet-api/rights.sql`) roles. All of them fail for a missing required grant or an extra disallowed grant. `planted/worker-rights.toml` registers 8 missing-grant and extra-grant controls across workers, ordinary producers, and due-now callers. 52 worker calls plus producer/reader negative controls are refused with `42501` or `P0002`/`22023`.
- **Bounds:** The statements of claim, settlement, split/child enqueue, blocking, cleanup, metrics, and startup on a freshly migrated PostgreSQL 16 database, plus real producer and due-now roles. `delete_drive` and `batch_cleanup_pg` both run their workers under their restricted role files.
- **Missing:** The `process_torrent` worker and ordinary producers still write `queue_jobs` directly (`ensure_process_torrent_jobs` is `SECURITY INVOKER`), and a right on a table or column does not tell queues apart. So a bug in the `process_torrent` worker could settle a job of another queue, queue one there, or give a job its tries back, and nothing in the database would stop it. The batch worker can do none of that: its functions fix the queue (migration 30), confine plan/page/metrics/cleanup operations, and enforce legal retry-count transitions against the locked row (migration 47). Therefore this has no level 4. Read-only deployment drift queries are documented in `bitmagnet-queue/CONTRACT.md` and `bitmagnet-processor/CONTRACT.md`, but CI cannot query a live production cluster.
- **Architecture:** [#295](https://github.com/dashed/bitmagnet/issues/295): the `process_torrent` worker still claims and settles directly on `queue_jobs` until Go's handler is off and it moves to functions that check the queue and retry transitions.
- **Way to L3:** The drivers and live-PG gates of the real workers and producers connect with roles made from `testdata/roles/*.sql`, compare expected vs effective grants, and refuse unauthorized operations.
- **Done when:** Every driver of a Rust program that writes connects with that program's role. Each bug of `planted/worker-rights.toml` is noticed.

## Crawler

### crawler-rights

The crawler starts only with all rights that it needs in the database, and needs none that isn't listed.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-db/src/rights.rs`, `testdata/roles/dht_crawler.sql`
- **Programs:** `bitmagnet-dht-crawler-app`
- **Ways around it:** none known
- **Now:** L3. Rust checks the role file before opening its DHT socket. In `whole_crawler` each Rust crawler connects to its own copy with a role made from that file. Separate sessions read back the torrents and jobs for comparison with Go. The restart test also checks the commits against `crawler_save.spock`.
- **Evidence:** `test save_pg::rights::the_crawler_needs_all_its_rights_and_no_more`, `test save_pg::rights::a_second_mark_needs_no_delete_right`, `test save_pg::rights::a_filter_that_another_role_made_needs_a_grant`, `test whole_crawler::both_crawlers_save_the_same_torrents`, `test whole_crawler::generated::both_crawlers_save_the_same_of_generated_worlds`, `generated whole_crawler`, `test whole_crawler::restarts::what_a_crawler_says_it_saved_outlives_it`, `generated crawler_lives`, `test whole_crawler::silence::both_crawlers_save_again_after_a_silence`
- **Refused:** 4 bugs planted in the code by [`planted/rights.toml`](spec/planted/rights.toml), when somebody starts them
- **About the controls:** One right too many is noticed too. A filter that another role made is refused without `SELECT` or without `UPDATE` on it, and passes with both.
- **Bounds:** PostgreSQL 16, the statements in `save_pg` and the enclosed worlds, including restarts and database silence. Go runs as the owner of another copy. The startup check runs once per process.
- **Missing:** A new statement outside these cases may need another right. The tests cover the crawler with the test role. They cannot establish what rights a running installation has.
- **Architecture:** None.
- **Way to L3:** Use the same file for the startup check and the disposable role. Check each listed right separately and exercise the real Rust program on a network that cannot reach outside.
- **Done when:** Every program that has a role compares it with its file when it starts.

## Queue

### queue-cleanup

The cleanup deletes a finished job once its time is up and never another one, and somebody does it in every step of the switch from Go to Rust and back.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/cleanup.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** `DELETE FROM (public\.)?queue_jobs` only in `bitmagnet-graphql/src/schema/queue_mutations.rs`, `bitmagnet-queue/src/purge.rs`; `TRUNCATE (TABLE )?(public\.)?queue_jobs` only in `bitmagnet-graphql/src/schema/queue_mutations.rs`; `FROM public\.queue_delete_overdue_jobs` only in `bitmagnet-queue/src/cleanup.rs`
- **Ways around it:** A user can delete jobs over GraphQL. That is no cleanup: it takes the queues and statuses that the user names, also jobs that still wait, and without a choice it empties the table. So does a reprocessing with `purge`. Over the JSON API a user can delete them too, but no job that a worker holds, and all of them only by asking for that.
- **Now:** L1, L2, L3. The batch worker does it if `--cleanup` is on, which it is not by default. The database chooses the jobs.
- **Specification:** `docs/dev/rust-rewrite/spec/queue_cleanup.spock`, `docs/dev/rust-rewrite/spec/cleanup_owner.spock`
- **Evidence:** `model queue_cleanup::*`, `model cleanup_owner::*`, `driver queue_cleanup::*`
- **Runs too, and counts for no level:** `generated cleanup_parity`
- **Refused:** L2: 11 in the same campaigns; L3: 4 in the same campaigns
- **Bounds:** Two jobs, and in the model four switches, a kill and an error. The drivers take 120 runs of 40 steps, the comparison 600 generated tables.
- **Missing:** Which jobs go is decided in SQL, so no proof covers it. The generated tables and the drivers do. It stays there: to decide it in Rust, the worker's role would need `DELETE` on `queue_jobs`, and then a mistake in the worker could delete a job that still waits. Somebody has to do the switch in the order that the contract says. Nothing in the programs keeps both cleaners from being off.
- **Architecture:** None.
- **Way to L3:** Spock drives both real cleaners through the switch. Ephyra compares them.
- **Done when:** Go's queue server is off, and the metric shows a sweep every ten minutes.
- **Depends on:** [#33](https://github.com/dashed/bitmagnet/issues/33)

### cleanup-sweep

A sweep of the cleanup is said to have got through only if it did, the next batch follows without a pause only after one that deleted something, and an error is reported as what it was.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/cleanup/sweep.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/cleanup.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L5. Proven for every state of a sweep, every answer of the database and every kind of failure. Which jobs go is `queue-cleanup`.
- **Evidence:** `harness bitmagnet_queue::cleanup::sweep::proofs::*`, `harness bitmagnet_queue::cleanup::proofs::*`
- **Proven:** A sweep is said to have got through if and only if its last batch was committed and was not a full one (`harness bitmagnet_queue::cleanup::sweep::proofs::a_sweep_got_through_if_and_only_if_its_last_batch_is_committed_and_not_full`); The next batch follows without a pause only after one that was full and deleted something, and otherwise after ten minutes (`harness bitmagnet_queue::cleanup::sweep::proofs::the_next_batch_follows_at_once_only_if_this_one_was_full_and_deleted_something`); An answer of fewer than no jobs, or of a full batch without a job, is an error, and any other is taken as it is (`harness bitmagnet_queue::cleanup::sweep::proofs::an_answer_is_taken_as_it_is_unless_it_contradicts_itself`); Each kind of error is called unknown if and only if the batch can have been committed, and timed out only if its time was up (`harness bitmagnet_queue::cleanup::proofs::a_failure_is_unknown_if_and_only_if_the_batch_can_have_been_committed`); Each failure ends the sweep, and is reported as the kind that it was (`harness bitmagnet_queue::cleanup::sweep::proofs::a_failure_is_reported_as_what_it_was`); How overdue a job was is said for all batches of this sweep, and for no earlier one (`harness bitmagnet_queue::cleanup::sweep::proofs::the_most_overdue_job_is_that_of_all_batches_of_this_sweep_and_of_no_other`); A batch has at least a second, and at most half of the time that a stop leaves if that is two seconds or more (`harness bitmagnet_queue::cleanup::sweep::proofs::a_batch_is_over_before_the_grace_is_if_that_is_two_seconds_or_more`)
- **Refused:** 10 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** One batch at a time, from any state. The clock, the loop that waits, the transaction and the metrics are outside. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5.
- **Architecture:** Done: the decision is a module of its own, without a clock and a database. An answer of the database that contradicts itself is an error. Before, a full batch without a job would have been repeated without a pause. The function never answers that, but nothing in Rust said so.
- **Way to L5:** Kani, for every value.
- **Done when:** The harness runs in CI, and each planted bug is refused.
- **Depends on:** [#254](https://github.com/dashed/bitmagnet/issues/254)

### backoff

The wait before a retry stays within its limits for every number of retries.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/backoff.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L5. Proven for every number of retries and every draw: the formula of Go up to the longest wait of 292 years, and no overflow. The seconds of a few numbers are compared with recorded ones of Go.
- **Evidence:** `harness bitmagnet_queue::backoff::proofs::*`
- **Proven:** Each wait lies between the shortest and the longest one for its number of retries, and both of these within the limits (`harness bitmagnet_queue::backoff::proofs::every_wait_lies_within_its_envelope`); Each wait is the one of the formula, or the longest of all from 310 retries on (`harness bitmagnet_queue::backoff::proofs::the_wait_is_the_formula_up_to_the_longest_wait`); For any reading of the clock, what is drawn for a wait is below its limit (`harness bitmagnet_queue::backoff::proofs::every_draw_is_below_its_limit`)
- **Refused:** 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** None for the number of retries. The clock and what the database does with the wait are outside. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5.
- **Architecture:** Done: the wait has a limit. It differs from Go from 310 retries on, where Go's overflows. No job gets there with today's limit of two retries.
- **Way to L5:** Kani, for every value.
- **Done when:** The harness runs in CI, and an overflow planted in the code is refused.

### lost-claims

A job whose process has died pauses before it runs again, so the others get their turn. No try is counted for it.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/started.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/claim.rs`, `migrations/00046_queue_job_starts.sql`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L1, L2, L3. The two-worker driver covered all 11 actions in 12 runs. A separate failure followed by a stop covered all four steps. The [seven planted faults](https://github.com/dashed/bitmagnet/actions/runs/51932358122/job/160566679686) produced all 13 predicted failures.
- **Specification:** `docs/dev/rust-rewrite/spec/lost_claims.spock`
- **Evidence:** `model lost_claims::*`, `driver lost_claims::*`
- **Runs too, and counts for no level:** `test queue_pg::lost_claims::*`
- **Refused:** L2: 13 in the same campaigns; L3: 3 in the same campaigns; 5 bugs planted in the code by [`planted/lost-claims.toml`](spec/planted/lost-claims.toml), when somebody starts them
- **Bounds:** Three jobs and two workers. Pauses are counted in claims of others, up to 2, and up to 4 with two jobs that are lost each time.
- **Missing:** A handler whose session has ended goes on without its row. If its process dies after that, nobody sees it: at most one death for each ended session. If the claim of a living worker fails, it takes back its note on another connection. If it can't, or another worker is faster, or the note arrives only after a stop has taken it back, the job pauses once for nothing. A crash of PostgreSQL empties the table of the notes. The worker in Go writes no notes.
- **Architecture:** None.
- **Way to L3:** Spock drives the real worker, whose process is ended during a job.
- **Done when:** The driver agrees with the model, and refuses a worker without the pause, one whose handler doesn't wait for the note, and one that leaves its note at a stop.
- **Depends on:** worker-loop, job-settlement

### claimed-priorities

The sole live process_torrent worker can claim jobs of every priority. Beside Go the organic claim respects the configured bound. Only a live classifier can take work that needs TMDB or search.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/admission.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. Kani proves the admission variant and priority restriction for every setting and signed priority. A refused payload with no decoded names reaches a final failure only as the sole consumer. Spock checks reachability through a guarded handoff. Both workers run on PostgreSQL. Spock and Everystate replay two successive jobs and a pair due together. Lean proves which of the pair the model chooses and when reducing signed priorities to three ranks preserves that choice.
- **Specification:** `docs/dev/rust-rewrite/spec/queue_ownership.spock`, `docs/dev/rust-rewrite/spec/both_workers.spock`, `docs/dev/rust-rewrite/spec/priority_handoff/PriorityHandoff.tla`, `docs/dev/rust-rewrite/spec/competing_jobs/Competing.tla`, `bitmagnet-lean/Bitmagnet/Queue/Competing.lean`
- **Evidence:** `model queue_ownership::guarded_rollout`, `model queue_ownership::bug_sole_has_a_priority_bound`, `model queue_ownership::bug_sole_has_a_priority_bound_strands_a_job`, `model both_workers::driven_handoff`, `model both_workers::bug_unguarded_handoff`, `driver both_workers::both_workers`, `driver both_workers::bug_high_priority_bound`, `driver both_workers::bug_short_lag`, `driver both_workers::sole_worker`, `driver both_workers::bug_not_sole`, `driver both_workers::handoff`, `driver both_workers::bug_worker_ignores_sole`, `driver both_workers::bug_go_ignores_off`, `chart competing_jobs/both`, `chart competing_jobs/bug_still_bounded`, `chart competing_jobs/bug_unguarded`, `theorem Bitmagnet.Queue.Competing.first_claim`, `theorem Bitmagnet.Queue.Competing.rank_preserves_claim`, `harness bitmagnet_queue::admission::proofs::*`
- **Evidence from elsewhere:** `generated competing_jobs`: The handoff driver starts both handlers. The Rust worker runs ProcessTorrentAdmission::of through worker_pg. The observer reads the locked row before the handler runs and checks the written content and final queue rows after both settlements.; `generated priority_handoff`: job_parity starts drive-both-workers.sh. Its Go driver starts the Rust worker in worker_pg, where ProcessTorrentWorker chooses the claim through ProcessTorrentAdmission::of. The test observes locks and committed rows. The driver records which worker settled the job.
- **Proven:** Sole settings never impose a priority bound. They select the Sole variant exactly when the classifier is live (`harness bitmagnet_queue::admission::proofs::the_only_consumer_leaves_no_priority_out`); Beside Go the claim choice excludes a priority exactly when the classifier is live and the priority exceeds a configured bound (`harness bitmagnet_queue::admission::proofs::beside_go_the_bound_is_the_one_that_is_set`); The admitted variant agrees with the live, sole and organic settings. Without a live classifier only FlagsOff is selected (`harness bitmagnet_queue::admission::proofs::a_worker_claims_only_what_it_can_do`); With no decoded names a refused payload ends in FailNow for a live sole worker and Abstain for every other setting (`harness bitmagnet_queue::admission::proofs::a_bad_payload_is_final_only_for_the_sole_worker`)
- **Refused:** L2: 5 in the same campaigns; L3: 5 in the same campaigns; 7 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** The payload proof starts with a refusal and no decoded names. It ends at the queue verdict. The proofs exclude SQL execution, statement text, handler I/O, decoding and startup. A sole worker claims even unsupported payloads and fails them. With no live classifier the decision allows only flags off. At startup `--sole` requires `--admit-organic`, `--admit-flags-on` and a TMDB key. The rollout model has two jobs and five switches. Progress assumes fair service and eventual key repair. The first 64 generated runs have at most one waiting job, a bound of 20 and a three-tick standby lag. Another 64 bring two supported jobs due together. One priority is below 20 and the other is at least 20. Only the job with the smaller number can be a retry. The competing chart allows four switches and assumes fair polls and successful finishes. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** The generated pairs exclude ties and competitors in the same rank. A retry can wait as long as new jobs keep coming. Images from before [#71](https://github.com/dashed/bitmagnet/pull/71) still have a bound as the only consumer.
- **Architecture:** Each poll uses one admission for the claim, the handler and the exclusion after a refusal.
- **Way to L5:** Kani checks admission and the verdict of an unreadable job. Spock checks the guarded switches and drives both workers. Ephyra varies signed priorities, whether a retry competes with a pending job and how Go returns to active service.
- **Done when:** The harnesses and handoff campaigns pass. A bound on the sole worker strands a job in the model. A high bound beside Go changes a real claim. Both readers refuse each altered observation at its first wrong step.
- **Depends on:** [#50](https://github.com/dashed/bitmagnet/issues/50)

### job-settlement

A claimed job runs unless it is late, can't be counted, or its last claim was lost. What its handler says decides how it ends, and each new try leaves one less.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/settlement.rs`, `bitmagnet-rs/crates/bitmagnet-queue/src/pause.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L5. Proven for both `process_torrent` and `process_torrent_batch` across every row status (`Waiting::of`), retry count, deadline flag, lost-claim pause count, handler outcome (`Complete`, `Split`, `BatchEnqueued`, `BatchRefused`, `Fail`, `FailNow`, `Abstain`, `TimedOut`, `Panicked`), and jitter draw. `claim.rs` delegates status validation (`Waiting::of`) and settlement selection (`Attempt::settle_outcome`) to `settlement.rs`, separates plan selection from commit confirmation (`ClaimEnd` / `resolve_claim_work`), and makes no settlement decision of its own.
- **Evidence:** `harness bitmagnet_queue::settlement::proofs::*`, `harness bitmagnet_queue::pause::proofs::*`
- **Proven:** Only `Pending` and `Retry` rows are accepted for claim and settlement; `Processed` and `Failed` rows are rejected (`harness bitmagnet_queue::settlement::proofs::only_pending_or_retry_rows_can_be_claimed`); A job runs exactly if its deadline hasn't passed, its counts can be written back and its last claim was not lost. One that is late or miscounted fails for good, one that was lost pauses, and its count stays (`harness bitmagnet_queue::settlement::proofs::a_job_runs_unless_it_is_late_or_miscounted_or_was_lost`); For any number of pauses before, a job whose claim was lost pauses for ten minutes at least and a day at most (`harness bitmagnet_queue::pause::proofs::a_pause_takes_ten_minutes_to_a_day`); The first pause takes ten minutes, and each one after it twice as long as the last, up to a day (`harness bitmagnet_queue::pause::proofs::each_pause_is_twice_the_last_up_to_a_day`); Each answer of the handler leads to its one settlement with the count of this run, and only a job with tries left waits for another (`harness bitmagnet_queue::settlement::proofs::the_answer_of_the_handler_settles_the_job`); Every handler outcome of both `process_torrent` and `process_torrent_batch` (`Complete`, `Split`, `BatchEnqueued`, `BatchRefused`, `Fail`, `FailNow`, `Abstain`, `TimedOut`, `Panicked`) chooses its exact legal settlement without overflow, leaves abstained retries unchanged, and applies backoff only to eligible retries (`harness bitmagnet_queue::settlement::proofs::every_handler_outcome_for_both_workers_chooses_a_legal_settlement`); Each new try leaves one run less, so no job is retried for ever (`harness bitmagnet_queue::settlement::proofs::every_retry_leaves_one_run_less`)
- **Assumed:** `Held::end` executes split child publication (`ensure_jobs_beside_claim`) and batch publication (`BatchInsert::add`) inside the same `BoundedTransaction` before parent settlement, and passes `HandlerOutcome::BatchEnqueued`/`BatchRefused` directly into `Attempt::settle_outcome` (`bitmagnet-rs/crates/bitmagnet-queue/src/claim.rs::Held`, watched by `planted/batch-settles.toml: a batch job whose jobs are refused is done`, `planted/splits.toml: a job is settled before its new jobs are asked for, as before`, `test queue_pg::batch_settles::a_batch_that_is_not_settled_has_added_nothing`, `test queue_pg::claim_reporting::two_consumers_never_double_settle_and_abstention_preserves_retries_for_both_workers`); `verdict_of` translates `bitmagnet-job-plan` decisions into `JobVerdict::Complete`, `Split`, `Fail`, `FailNow`, or `Abstain` without dropping children (`bitmagnet-rs/crates/bitmagnet-queue/src/plan_verdict.rs::verdict_of`, watched by `test worker_pg::committed_effects::every_commit_of_a_split_is_a_step_of_the_model`)
- **Refused:** 23 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** 23 Kani controls in `kani_controls.py` (`19 SETTLEMENT + 4 PAUSE`) mutate `Waiting::of`, `Seen::begin`, `HandlerOutcome::said`, `Attempt::settle`, and `pause::seconds`; every mutation is refuted for its predicted assertion, alongside compile-time linear-ownership controls in `planted/queue-one-owner.toml` (refusing double `Attempt::settle_outcome`, double `Held::end`, and double `Claimed::work`).
- **Bounds:** None for the row status, retry counts, handler outcome, and jitter draw. What PostgreSQL does with the settlement is outside, and so is the clock that says whether the deadline has passed. Whether the last claim was lost is read from the database, see `lost-claims`. That it can store each error text is tested, not proven (`ErrorText`). Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5. Go has its own settlement rules. See `fresh-classification` for the checks when its worker asks to try again with fresh inputs, and `silent-claims` / `batch-jobs` for live PostgreSQL commit-outcome, two-consumer conflict, rollback, and split/batch publication checks.
- **Architecture:** Done: `settlement.rs` owns row-status filtering (`Waiting::of`), pre-run refusal/pause (`Seen::begin`), and every handler outcome for both queue workers (`HandlerOutcome::said` / `Attempt::settle_outcome`), while `claim.rs` executes the chosen plan in one `BoundedTransaction`.
- **Way to L5:** Kani, for every value.
- **Done when:** The harnesses run in CI, and each planted bug is refused.

## Classification and deletion

### commit-outcome

A commit whose reply is lost counts as unknown, never as done or as rolled back.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-db/src/bounded.rs`
- **Programs:** `bitmagnet-processor`, `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`save-outcome`](../../../bitmagnet-rs/.semguard/rules/save-outcome.dl); `\b(pool(\(\))?|connection)\s*\.begin(_with)?\(` only in `bitmagnet-commit-trace/src/observer.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4. The worker, crawler, importer, service, and GraphQL mutation writers all commit through `BoundedTransaction` (`bitmagnet-db`). Direct deletions also use `Write`. Independent PostgreSQL sessions in `bounded_pg` check a confirmed write, a deferred constraint refusal, and both possible database states when no answer arrives. GraphQL queue and tag mutation PostgreSQL tests also drop the connection both before and after `COMMIT` through a proxy, confirming `Unknown` in both cases and reading both durable outcomes independently. The tests must catch reporting either confirmed outcome as unknown, as well as turning silence into either outcome.
- **Specification:** `docs/dev/rust-rewrite/spec/lost_replies.spock`, `docs/dev/rust-rewrite/spec/source_commits.spock`, `docs/dev/rust-rewrite/spec/source_commits/SourceCommit.tla`
- **Evidence:** `model lost_replies::*`, `model source_commits::*`, `chart source_commits/*`, `driver lost_replies::*`, `test bounded_pg::a_commit_gives_out_what_it_has_written`, `test bounded_pg::a_commit_that_fails_gives_out_the_error`, `test bounded_pg::a_commit_without_an_answer_is_unknown`, `test bounded_pg::a_commit_that_is_answered_with_unknown_is_unknown`, `test bounded_pg::without_a_commit_nothing_is_written`
- **Evidence from elsewhere:** `test save_pg::sources::a_batch_counts_as_saved_only_if_postgresql_says_so`: The source writer commits through this owner. Spock checks the sightings and the reported counts for both ways to lose a reply, expiry and success. Everystate also checks the rows after the proxy acts. On expiry the worker has given up while the proxy still holds the commit.; `driver crawler_save::*`: The real crawler loses replies on its commits here, and they go through this owner; `test save_pg::blocked::a_deletion_distinguishes_a_refusal_from_a_lost_reply`: The direct deletion goes through Write, which commits through this owner
- **Runs too, and counts for no level:** `test worker_pg::lost_replies::*`
- **Refused:** L2: 3 in the same campaigns; L3: 6 in the same campaigns; 4 bugs planted in the code by [`planted/transactions.toml`](spec/planted/transactions.toml), when somebody starts them
- **Bounds:** Up to three faults in a history of the worker or the torrent writer. The source model allows four successive scrapes of two saved torrents and one absent torrent. The PostgreSQL test takes one order of the four outcomes with no competing writer.
- **Missing:** The database, the driver and the network are outside the model. `bitmagnet-commit-trace/src/observer.rs` opens direct transactions only against disposable test databases.
- **Architecture:** Each write goes through `BoundedTransaction` or `Write`, whose commit has three answers and a time limit.
- **Way to L4:** CI's `only_in` pattern forbids `.begin(` in production code outside `bitmagnet-db`, and Semguard guards `SaveError::Unknown`.
- **Done when:** Only `bitmagnet-db` begins a transaction that writes in production.
- **Depends on:** [#52](https://github.com/dashed/bitmagnet/issues/52)

### lock-order

Transactions that are written with `Write` never wait for each other in a circle.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-db/src/write.rs`, `bitmagnet-rs/crates/bitmagnet-lock-order/src/lib.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-importer`, `bitmagnet-processor`
- **Choke points:** Semguard's rule [`lock-order`](../../../bitmagnet-rs/.semguard/rules/lock-order.dl); `\bBoundedTransaction::begin\(` only in `bitmagnet-db/src/write.rs`
- **Ways around it:** No Rust crate outside `bitmagnet-db` begins a writing transaction via `BoundedTransaction::begin`. Go's transactions have orders of their own: it writes the sources of a batch of scrapes in the order in which they arrived, without a lock on the torrents. A deletion by the worker or by a user waits for none of those rows. But the first source of a torrent waits for its deletion, by the foreign key, and then the batch fails. Go's importer has no lock on the torrents whose hints it writes, so a user's deletion can still wait for it in a circle (`known_limit_an_importer_of_go`). Against that importer, torrents first is no better than hints first, only different. PostgreSQL ends one of the two after a second, and either of them starts again, Go's importer at most twice.
- **Now:** L1, L2, L3, L5, L6. Every Rust writer (the worker, crawler torrent/source saves, queue claim/cleanup/producer, importer, and JSON API) opens its writing transactions through `Write` (and `RestingWrite` for resting claims); no external crate may touch `BoundedTransaction`. The driver takes the steps of the model with real transactions, and reads from PostgreSQL who has what and who waits for whom. Lean proves directly over the Aeneas-translated `bitmagnet-lock-order` crate that any number of programs following the model cannot wait in a circle (`no_circle`), at least one can always proceed (`somebody_waits_for_nobody`), and the translated crate refines the independent `Nat`-ordered `LockOrder.Spec` transition system (`lock_order_refines_spec`, `reachable_refines_spec`). CI requires `all_is_the_order` and both refinement theorems to fail when the ranks of torrents and sources are swapped, and `Lock.may_wait_for_spec` plus both refinement theorems to fail when a kind may follow itself. The proof assumes that each statement waits only for the declared locks and takes them in key order.
- **Specification:** `docs/dev/rust-rewrite/spec/lock_order.spock`, `docs/dev/rust-rewrite/spec/deletion_locks.spock`, `bitmagnet-proofs/LockOrder/Spec.lean`
- **Evidence:** `model lock_order::*`, `driver lock_order::*`, `model deletion_locks::*`, `proof bitmagnet_lock_order.*`, `refinement bitmagnet_lock_order.*`
- **Proven:** `Lock::may_wait_for` terminates and returns a boolean answer for every pair of lock kinds (`proof bitmagnet_lock_order.may_wait_for_answers`); `Lock::may_wait_for` induces a strict total order on lock kinds with no self-waiting (`proof bitmagnet_lock_order.one_comes_first`); `Lock::ALL` contains every lock kind in strict `may_wait_for` order (`proof bitmagnet_lock_order.all_is_the_order`); No reachable state of any number of programs following `Lock::may_wait_for` and strict key order can form a wait cycle (`proof bitmagnet_lock_order.no_circle`); Among any finite nonempty set of programs in any reachable state, at least one waits for nobody (`proof bitmagnet_lock_order.somebody_waits_for_nobody`); Positive witness that waiting between reachable programs is non-vacuous (`proof bitmagnet_lock_order.somebody_can_wait`); `Lock::may_wait_for` and `Lock::ALL` functionally refine the canonical abstract `Nat` lock order on all inputs (`refinement bitmagnet_lock_order.lock_order_refines_spec`); Every reachable multi-program state using `bitmagnet_lock_order` simulates a reachable state of abstract `Nat`-ordered `LockOrder.Spec`, preserves `Waits` in both directions, and reflects deadlock-freedom (`refinement bitmagnet_lock_order.reachable_refines_spec`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-db/src/write.rs`: Async PostgreSQL `Write` and `RestingWrite` typestate enforcing `After<At>` against `Lock::may_wait_for` at compile time via `const` assertions for every pair; covered at L3 by `driver lock_order::*`, `rule lock-order`, and `planted/lock-order.toml`
- **Assumed:** Every `Write` step's `After<At>` trait implementation matches `Lock::may_wait_for` in both directions via compile-time assertions (`bitmagnet-rs/crates/bitmagnet-db/src/write.rs::After`, watched by `planted/lock-order.toml: the types let a transaction wait for one kind twice`, `planted/lock-order.toml: the types let a transaction go back`)
- **Refused:** L2: 5 in the same campaigns; L3: 2 in the same campaigns; 2 bugs planted in the code by [`planted/lock-order.toml`](spec/planted/lock-order.toml), when somebody starts them
- **About the controls:** In the same campaigns: five models and two drivers without one of the rules. And `planted/lock-order.toml`: CI plants bugs in `bitmagnet-lock-order`, translates it again, and Lean refuses both the L5 proofs (`all_is_the_order`, `no_circle`, `one_comes_first`, `somebody_waits_for_nobody`) and the L6 refinement theorems (`lock_order_refines_spec`, `reachable_refines_spec`), while `rustc` refuses out-of-order and duplicate steps in `write.rs`, `claim.rs`, and `pg_save.rs`, and PostgreSQL tests catch two source-lock ordering deadlocks; `api-changes` has two more in user deletion.
- **Bounds:** Lean covers any number of programs, steps, locks, and strict key orders. The Spock model checks up to three programs with one lock of each of four kinds, and two with two locks of each.
- **Missing:** Foreign keys, triggers and unique indexes may lock rows outside the declared step. Nothing checks statically that a caller holding another transaction or a claim declares it with `Write::beside`.
- **Architecture:** Done for Rust transaction entry points: every Rust writer now uses `Write` / `RestingWrite`, and Semguard (`lock-order`) plus `only_in` restrict `BoundedTransaction` to `bitmagnet-db`.
- **Way to L6:** Types for the order, Semguard rules forbidding direct `BoundedTransaction` use outside `bitmagnet-db`, Spock for what goes wrong without each rule, and Aeneas + Lean for any number of transactions.
- **Done when:** Only `bitmagnet-db` begins a transaction that writes, and CI plants bugs in the order that the proof refuses.
- **Depends on:** [#239](https://github.com/dashed/bitmagnet/issues/239), [#52](https://github.com/dashed/bitmagnet/issues/52)

### deletions

A torrent that the classifier deletes goes away, and no other, nor one that changed since it was read.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-blocking/src/deletion.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/versions.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** Semguard's rule [`deletions`](../../../bitmagnet-rs/.semguard/rules/deletions.dl); `DELETE FROM (public\.)?torrents\b` only in `bitmagnet-blocking/src/deletion.rs`; `Doomed::AskedFor\b` only in `bitmagnet-graphql/src/schema/torrent_delete_mutations.rs`; `Doomed::CrawlerBlock\b` only in `bitmagnet-dht-crawler/src/blocked_torrents.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4.
- **Specification:** `docs/dev/rust-rewrite/spec/delete_jobs.spock`, `bitmagnet-lean/Bitmagnet/Blocking/Versions.lean`
- **Evidence:** `model delete_jobs::*`, `driver delete_jobs::*`, `theorem Bitmagnet.Blocking.Versions.*`, `test bitmagnet_blocking::versions::beside_lean::*`
- **Runs too, and counts for no level:** `generated deletes`, `test worker_pg::deletes::*`, `generated versions`
- **Refused:** L2: 6 in the same campaigns; L3: 8 in the same campaigns
- **About the controls:** In the same campaigns, and bugs planted in the Rust code, one at a time and started by hand: those of [`delete-jobs`](spec/planted/delete-jobs.toml), those of `stale-results` that delete, and those of [`versioned-mutation`](spec/planted/versioned-mutation.toml), in `hold_unchanged` and in the loader that reads the versions
- **Bounds:** None for the theorems, but they take it that the versions come from the same snapshot as the rows that are classified, and that no transaction number comes back between a read and its comparison, for which 2^32 transactions would have to begin. Three torrents and one job at a time in the model, 27 histories for each setup, 80 generated ones, and 1,500 generated histories of other transactions beside `hold_unchanged`. A torrent of which someone is writing a source is not deleted but classified again. `delete_and_block`, which takes a bare hash, still waits for that, and with a scrape of several torrents the two can deadlock. Then PostgreSQL ends one of them after a second: reproduced with the SQL of both, not with the programs. It is rare and loses no torrent. Either the job has used up one attempt and runs again, or the counts of that scrape are missing ([#230](https://github.com/dashed/bitmagnet/issues/230)).
- **Missing:** A proof about the SQL itself: the theorems are about a definition in Lean that says what the statements do, and a comparison tries some orders of steps.
- **Architecture:** Done: one statement, in one file, and a parameter that says who decided.
- **Way to L4:** Lean proves the rule of versions for any number of writers, about a definition that is compared with the code. Types for the parameter.
- **Done when:** `DELETE FROM torrents` is left in one file, and a classifier's deletion without a version does not compile.
- **Depends on:** [#47](https://github.com/dashed/bitmagnet/issues/47), [#101](https://github.com/dashed/bitmagnet/issues/101)

### version-decision

Only unchanged torrents with the required locks are accepted. Each retry considers fewer hashes and each distinct hash gets one answer..

- **Owner:** `bitmagnet-rs/crates/bitmagnet-unchanged/src/lib.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L5. The classifier uses the same Rust decision for saves and deletions. A deletion also requires the hint lock. The transaction supplies the versions and the locks each round.
- **Specification:** `bitmagnet-proofs/Unchanged/Promises.lean`
- **Evidence:** `proof bitmagnet_unchanged.*`
- **Proven:** The request lists precisely the hashes still awaiting a decision (`proof bitmagnet_unchanged.it_asks_for_those_that_are_left`); Each reachable round implements the specified decision for the reported locks and current versions (`proof bitmagnet_unchanged.every_round`); Each accepted hash has a current version matching a version read for it, with the locks required for this operation (`proof bitmagnet_unchanged.only_what_was_read_is_written`); The terminal held, changed and gone lists together contain each input hash exactly once (`proof bitmagnet_unchanged.nothing_is_lost`); With no hashes left to ask for, none is held and each input hash occurs once among changed and gone (`proof bitmagnet_unchanged.nothing_is_lost_without_a_lock`); A retry strictly decreases the number of remaining hashes (`proof bitmagnet_unchanged.fewer_each_time`); When all remaining versions and locks satisfy the rule, the round accepts them all (`proof bitmagnet_unchanged.what_is_fine_goes_through`)
- **Refused:** 10 bugs planted in the code by [`planted/unchanged.toml`](spec/planted/unchanged.toml), when somebody starts them
- **About the controls:** Ten changes to the decision are checked both by the Rust tests and by translating the changed crate and replaying the proofs.
- **Bounds:** The proofs cover every reachable round for one fixed operation and any number of inputs. For a repeated hash the first occurrence determines its version. The conclusions concern the supplied values. They rely on the translation by Charon and Aeneas.
- **Missing:** The SQL that reads versions, takes locks, rolls back and commits remains outside this proof. See fresh-classification and deletions for the database checks and assumptions on writers.
- **Architecture:** The decision is in a separate Rust crate without dependencies.
- **Way to L5:** Lean proves safety, accounting and progress for the translated Rust functions.
- **Done when:** The translation matches the crate. Lean checks the seven results and each planted error breaks a proof and a Rust test.
- **Depends on:** [#48](https://github.com/dashed/bitmagnet/issues/48)

### fresh-classification

A result is saved only for the version of the torrent that it was made from, and one row is left.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-unchanged/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/versions.rs`, `bitmagnet-rs/crates/bitmagnet-processor/src/persist.rs`
- **Programs:** `bitmagnet-processor`
- **Choke points:** `(INSERT INTO|UPDATE|DELETE FROM) (public\.)?torrent_contents\b` only in `bitmagnet-processor/src/persist.rs`
- **Ways around it:** A Go worker from before the comparison can leave an extra row. The historical control is `known_limit_two_rows_for_one_torrent`. Lean's `known_limit_go_adds_an_association` explains why the foreign key alone cannot protect a save. The mixed driver observes the results of both workers at step boundaries and cannot prove that each writer holds its locks. Go excludes hashes missing at the first read from the comparison. A request without a save still skips the write, including a deletion alone.
- **Now:** L1, L2, L3. Go's `writeIfCurrent` guards a plan with at least one save. A changed or gone save or deletion target defers the whole plan without edits or a child for the failed subset. A committed deferral moves only the due time on the same job. A lost reply can leave either due time. Rust can save a current result and split off the changed target.
- **Specification:** `docs/dev/rust-rewrite/spec/stale_results.spock`, `docs/dev/rust-rewrite/spec/same_torrent.spock`, `docs/dev/rust-rewrite/spec/same_torrent/SameTorrent.tla`, `docs/dev/rust-rewrite/spec/deferred_jobs.spock`, `docs/dev/rust-rewrite/spec/deferred_reply/DeferredReply.tla`, `docs/dev/rust-rewrite/spec/changed_reply/ChangedReply.tla`, `bitmagnet-lean/Bitmagnet/Blocking/Versions.lean`, `bitmagnet-lean/Bitmagnet/Queue/ChangedVerdict.lean`
- **Evidence:** `proof bitmagnet_unchanged.*`, `model stale_results::*`, `driver stale_results::*`, `model same_torrent::*`, `driver same_torrent::*`, `chart same_torrent/*`, `model deferred_jobs::*`, `trace deferred_jobs/*`, `chart deferred_reply/*`, `theorem Bitmagnet.Blocking.Versions.*`, `theorem Bitmagnet.Queue.ChangedVerdict.*`, `test bitmagnet_blocking::versions::beside_lean::*`
- **Evidence from elsewhere:** `generated changed_batch`: The Rust test drives Go's classification handler and checks the committed association, tags and job for the failed subset; `generated changed_reply`: The Rust worker retries the parent or splits off the changed target. Separate reads check the associations, queue rows and start notes through restart; `test worker_pg::lost_replies::the_worker_locks_the_torrent_only_after_the_lookup`: An independent connection checks which rows the Rust worker holds during a slow lookup, before each commit and after settlement; `test worker_pg::lost_replies::changed::go::go_finishes_the_delayed_child`: Go takes over a delayed child after Rust commits a split. The test reads the final rows and checks that both jobs finish
- **Runs too, and counts for no level:** `test worker_pg::stale::*`, `generated versions`, `test writer_load_pg::the_version_is_that_of_the_rows_that_were_loaded`
- **Refused:** L2: 34 in the same campaigns; L3: 12 in the same campaigns
- **About the controls:** In the same campaigns, and bugs planted in the Rust code, one at a time and started by hand: those of [`stale-results`](spec/planted/stale-results.toml) and [`versioned-mutation`](spec/planted/versioned-mutation.toml), in `hold_unchanged` and in the loader that reads the versions
- **Bounds:** The version proof assumes each writer of `torrent_contents` locks the torrent, versions and rows come from one snapshot and no transaction number recurs before comparison (2^32 transactions). The models cover up to two workers, two torrents and three requests. PostgreSQL runs 30 histories per Rust pair setup, 100 with Go and Rust on one torrent and 1,500 histories beside `hold_unchanged`. The mixed driver advances due times. The 133 Lean comparisons use 11 Go queue histories (55 snapshots), four fixed and 96 generated Go batches, four Rust inputs with five pairs of commit outcomes each, and two handoffs to Go. The restart tests allow at most one fault, then stable inputs and successful commits. Progress needs another eligible poll before expiry.
- **Missing:** A proof about the SQL itself, and a save without a comparison that does not compile.
- **Architecture:** None for this level. The save and the deletion share one comparison, `UnchangedTorrents`.
- **Way to L3:** Lean proves the version rule for any number of writers. Its 16 `ChangedVerdict` theorems use the verdicts and transaction boundaries as inputs. The [comparison](../../../bitmagnet-lean/README.md#when-a-classification-changes) checks Go observations and the first Rust settlement. Everystate checks `ChangedReply` through the final empty poll.
- **Done when:** The mixed driver must refuse each unchecked model. Once Go's worker is retired, CI must find only `persist.rs` writing `torrent_contents`.
- **Depends on:** queue-covers-change, [#48](https://github.com/dashed/bitmagnet/issues/48), [#85](https://github.com/dashed/bitmagnet/pull/85)

### user-changes

What a user is told of a deletion, a tag, a reprocess or a purge is true, a refused request changed nothing, and only an import brings a deleted torrent back.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/changes.rs`, `bitmagnet-rs/crates/bitmagnet-service/src/changes/reprocess.rs`, `migrations/00048_reprocess_batch_requests.sql`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Choke points:** `(INSERT INTO|UPDATE|DELETE FROM) (public\.)?reprocess_batch_requests\b` only in `bitmagnet-service/src/changes/reprocess.rs`
- **Ways around it:** The mutations of GraphQL, for as long as they are there: a purge waits for the worker, a reprocess classifies beside it, and a deletion that is sent again hits a torrent that was imported since. Go's server too, and nothing drives its changes beside a worker.
- **Now:** L1, L2, L3. JSON API changes run through `Changes::make` inside a single `Write` transaction. Bulk reprocess (`ReprocessMany`) records a durable `(request_id, updated_before)` receipt in `public.reprocess_batch_requests` in the same transaction as `insert_job_once`; neither `queue_delete_overdue_jobs()` nor `POST /api/queue/purge` deletes receipts, and the `api_changes` role has only `SELECT` and `INSERT` on that table.
- **Specification:** `docs/dev/rust-rewrite/spec/user_changes.spock`, `docs/dev/rust-rewrite/spec/reprocess_batch_receipt.spock`
- **Evidence:** `model user_changes::*`, `model reprocess_batch_receipt::*`, `driver user_changes::*`
- **Runs too, and counts for no level:** `test changes_pg::*`
- **Refused:** L2: 22 in the same campaigns; L3: 3 in the same campaigns
- **Bounds:** One torrent, two requests, one worker, and up to one import and one failure of the worker. 30 histories on PostgreSQL. The crawler is only in the model, and a rematch is not driven. `reprocess_batch_receipt.spock` checks two request IDs across 4 clock ticks, settlement, overdue cleanup, operator purge, and replays.
- **Missing:** The mutations of GraphQL are still there, and go around it.
- **Architecture:** Each change is one type with an answer, and one function opens the transaction, makes the change, commits and answers.
- **Way to L4:** The same driver sends the requests of the JSON API, and the model has none of the exceptions of GraphQL.
- **Done when:** `driven` replaces `driven_as_before` in the tests, and a change that answers before its commit does not compile.
- **Depends on:** [#44](https://github.com/dashed/bitmagnet/issues/44)

### blocked-stays-blocked

The hash of a deleted torrent is in the filter once the deletion is reported, whoever else writes it and whatever is killed.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-blocking/src/deletion.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/seen.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/versions.rs`, `bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs`, `bitmagnet-rs/crates/bitmagnet-bloom/src/partial.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-processor`, `bitmagnet-dht-crawler-app`, `bitmagnet-graphql`
- **Choke points:** Semguard's rule [`deletions`](../../../bitmagnet-rs/.semguard/rules/deletions.dl); `lo_put\(\$1|UPDATE (public\.)?bloom_filters|INSERT INTO (public\.)?bloom_filters` only in `bitmagnet-blocking/src/filter.rs`
- **Ways around it:** Go has a buffer of its own, and loses what is in it when it is killed.
- **Now:** L1, L2, L3. Every Rust caller hands over its transaction to delete torrents. Only the filter can give it back to commit. Dropping it rolls the deletion back. A waiter reads the page after the previous writer commits.
- **Specification:** `docs/dev/rust-rewrite/spec/blocked_hashes.spock`, `docs/dev/rust-rewrite/spec/deletion_locks.spock`, `docs/dev/rust-rewrite/spec/shared_filter.spock`, `docs/dev/rust-rewrite/spec/stable_filter.spock`, `docs/dev/rust-rewrite/spec/classified_filter/SharedFilter.tla`, `bitmagnet-lean/Bitmagnet/Blocking/AfterWait.lean`
- **Evidence:** `model blocked_hashes::*`, `model deletion_locks::*`, `model shared_filter::*`, `driver shared_filter::*`, `generated blocked_histories`, `test filter_pg::*`, `test save_pg::blocked::a_deletion_*`, `theorem Bitmagnet.Blocking.AfterWait.every_commit_and_no_refusal_counts`, `theorem Bitmagnet.Blocking.AfterWait.reading_before_the_wait_can_lose_the_mark`
- **Evidence from elsewhere:** `test changes_pg::a_deletion_*`: The API router handles a user's deletion through `delete_seen` and the tests check the committed rows with another connection.; `generated classified_filter`: job_parity starts drive-shared-filter.sh with two Go writers. The ordinary manager and WithClassifiedDeletion act on three hashes. Rust reads the committed rows and filter. The caller has already authorized the classified deletion.
- **Refused:** L2: 19 in the same campaigns; L3: 5 in the same campaigns
- **About the controls:** The planted `delete-jobs` edit makes the filter report success without writing. `api-changes` omits the delete or its mark. `blocked-saves` skips the check for a concurrent save. Spock and Everystate refuse changed observations of the failure, wait, row or mark. The driver also checks an independent final read. Reading too early breaks EveryDeletionMarked and never committing breaks BothFinish in the chart.
- **Bounds:** The filter forgets on purpose, so a hash can leave it again after some thousand others. One or two of our processes beside one of Go, and a few hashes. The classified test runs both commit orders for four generated inputs after one refusal. The chart has only 13 states. Progress assumes the driver releases each commit. The Lean proof assumes no collisions or ageing to zero and a fresh snapshot after the wait.
- **Missing:** Go can still lose a buffered hash. Rust types cannot establish that the filter writer put the right bits on disk.
- **Architecture:** The private deletion statement returns a `Deleted` holding the transaction and the hashes. A direct request blocks even absent hashes and rechecks for concurrent saves. A checked request blocks only the rows it deletes.
- **Way to L4:** The filter owns the transaction until it has applied the block. The two lock steps stay in order. Other writers would need the same guarantee.
- **Done when:** Every writer commits the deletion and the filter update together. A caller that skips the filter cannot commit.
- **Depends on:** [#34](https://github.com/dashed/bitmagnet/issues/34), [#101](https://github.com/dashed/bitmagnet/issues/101)

### filter-cells

A write to a cell of the filter changes no other cell, a cell never goes below zero, and right after an entry is added it is found.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-bloom/src/lib.rs`
- **Programs:** `bitmagnet-processor`, `bitmagnet-dht-crawler-app`
- **Choke points:** Semguard's rule [`filter-cells`](../../../bitmagnet-rs/.semguard/rules/filter-cells.dl)
- **Ways around it:** none known
- **Now:** L5. Proven for every content and every size that the constructor accepts, so also for both filters of production. What was just added is found directly afterwards. **It is not found forever**: the filter forgets on purpose, and an entry can be gone after three more. Recorded filters of Go are compared as well.
- **Evidence:** `harness bitmagnet_bloom::proofs::*`
- **Proven:** A write to a cell changes no other cell (`harness bitmagnet_bloom::proofs::writing_a_cell_changes_its_bits_and_no_others`); A cell never goes below zero (`harness bitmagnet_bloom::proofs::a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero`); Right after an entry is added it is found, in a filter with five hash functions as in production (`harness bitmagnet_bloom::proofs::right_after_add_an_entry_is_found`)
- **Refused:** 21 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** The proofs are about a filter in one piece. The worker touches only some pages of the shared one, with the same functions, and that it takes the right page is compared in generated cases. Whole entries and the bytes of a stream are for five hash functions, as in production. That the hash is the one of Go is for recorded cases only. Proofs about entries replace the functions about cells by what is proven about them, and that step is by hand. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5.
- **Architecture:** Done: the loop of a decrement has no division.
- **Way to L5:** Kani, for every value of a byte, an index and a start.
- **Done when:** The harnesses run in CI, and a wrong mask, a wrong shift and a decrement below zero are each refused.

### parsers

The parsers and the classifier answer as Go's do.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-classifier/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-release/src/title.rs`, `bitmagnet-rs/crates/bitmagnet-model/src/enums.rs`, `bitmagnet-rs/crates/bitmagnet-fts/src/tokenizer.rs`, `bitmagnet-rs/crates/bitmagnet-fts/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-textmatch/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-textmatch/src/levenshtein.rs`
- **Programs:** `bitmagnet-processor`
- **Ways around it:** none known
- **Now:** L3. Both give the same answer to every generated input, and CI compares them. Planted bugs in the classifier and each parser are caught by the Go-parity properties.
- **Evidence:** `generated classification`, `generated video_content`, `generated file_extension`, `generated title_normalization`, `generated title_distance`, `generated best_title_match`, `generated search_query`, `generated search_tokens`
- **Refused:** 8 bugs planted in the code by [`planted/parsers.toml`](spec/planted/parsers.toml), when somebody starts them
- **About the controls:** Eight planted bugs in `planted/parsers.toml` (covering classification, video content parsing, file extension extraction, tokenization, tsquery translation, title normalization, Levenshtein distance, and best-match threshold) are each refused by the Go-parity tests, alongside three historical bugs fixed in [#23](https://github.com/dashed/bitmagnet/pull/23).
- **Bounds:** 20,000 generated inputs for each. A fault that both have is not found.
- **Missing:** Nothing for level 3. Here Go is the specification; a fault shared by both Go and Rust is outside parity testing.
- **Architecture:** None.
- **Way to L3:** A list in `planted/parsers.toml` verified against the Go live oracle.
- **Done when:** The comparison notices each bug of that list.
- **Depends on:** [#57](https://github.com/dashed/bitmagnet/issues/57)

## Search and storage

### index-follows

A search index has every change up to its watermark, also after a power cut or once old deletions are pruned, and catches up with a backlog of any size.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-search/src/writer.rs`, `bitmagnet-rs/crates/bitmagnet-search/src/follow.rs`
- **Programs:** `bitmagnet-search`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. PostgreSQL remembers how far old deletions were pruned, whoever does it. An index that has missed one stops, and its log asks for a new index. Kani proves that `carve_window` leaves no gaps across a backlog of any size while honoring lag and width bounds, `follow_sleep_secs` drains backlog immediately only after success, and `SharedWriter` permanently disables itself after a failed rollback.
- **Specification:** `docs/dev/rust-rewrite/spec/index_follow.spock`, `docs/dev/rust-rewrite/spec/index_follow/IndexFollow.tla`
- **Evidence:** `model index_follow::*`, `chart index_follow/*`, `driver index_follow::*`, `harness bitmagnet_search::follow::proofs::*`, `harness bitmagnet_search::writer::proofs::*`
- **Runs too, and counts for no level:** `generated index_follow_*`, `test follow_pg::*`
- **Proven:** For every `i64` watermark, clock, lag, and cap, `carve_window` returns `Some` iff `lagged_until > watermark`, respects lag and cap, and chains consecutively across any remaining backlog with no gap (`harness bitmagnet_search::follow::proofs::carve_window_leaves_no_gap_respects_lag_and_bounds_width`); `follow_sleep_secs` sleeps 0 iff the last tick succeeded and backlog remains; otherwise it sleeps at least `interval_secs` (`harness bitmagnet_search::follow::proofs::follow_sleep_secs_drains_backlog_immediately_only_after_success`); A failed rollback transitions `SharedWriter` to unwritable, and unwritable is absorbing across all subsequent events (`harness bitmagnet_search::writer::proofs::failed_rollback_permanently_disables_writer`)
- **Refused:** L2: 32 in the same campaigns; L3: 9 in the same campaigns; 2 bugs planted in the code by [`planted/pruned-deletions.toml`](spec/planted/pruned-deletions.toml), when somebody starts them; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Planted pruning controls are in `planted/pruned-deletions.toml`; five Kani controls (`FOLLOW` and `WRITER` in `kani_controls.py`) verify the window carving, lag clamping, backlog sleep, and writer-disable proofs.
- **Bounds:** Unbounded `i64` / `u64` / `u32` Kani proofs cover `carve_window`, `lagged_until`, `window_has_backlog`, `follow_sleep_secs` (`interval_secs` in `1..=3600`), and `writer::mode_after_end`. Before migration 44, the follower can't tell whether it has missed a deletion (`before_prunes_are_noticed`). No commit is later than the lag of 30 seconds (`known_limit_a_commit_later_than_the_lag`).
- **Missing:** Nothing for level 5 on window carving, backlog sleep, and writer disable-on-failed-rollback. Database/Tantivy I/O wiring and the 30-second late-commit lag window remain tested at level 3 by `driver index_follow::*`, `generated index_follow_*`, and `test follow_pg::*`.
- **Architecture:** Done: added zero-stub Kani proofs over `follow::carve_window`, `follow::lagged_until`, `follow::window_has_backlog`, `follow::follow_sleep_secs`, and `writer::mode_after_end`, with 5 Kani controls.
- **Way to L5:** Kani proofs over `follow.rs` and `writer.rs` pure window/sleep/writer-mode transitions, alongside Spock/TLA+ models and live-PG tests.
- **Done when:** Theorems about the real function, and the limit of late commits gone or decided.
- **Depends on:** [#213](https://github.com/dashed/bitmagnet/issues/213), [#56](https://github.com/dashed/bitmagnet/issues/56), [#101](https://github.com/dashed/bitmagnet/issues/101)

### follower-wait

A follower whose rounds fail always pauses, and never longer than five minutes, whatever its interval and however often it fails.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-common/src/backoff.rs`
- **Programs:** `bitmagnet-search`, `bitmagnet-parquet`
- **Ways around it:** none known
- **Now:** L5. Proven for every interval and every number of failures: the first failure waits the interval, each further one twice as long, up to five minutes, and nothing overflows.
- **Evidence:** `harness bitmagnet_common::backoff::proofs::*`
- **Proven:** There is a pause after every round, and after a failure it is never longer than five minutes (`harness bitmagnet_common::backoff::proofs::a_loop_always_pauses_and_after_a_failure_at_most_five_minutes`); The first failure waits the interval, or the longest wait if that is less (`harness bitmagnet_common::backoff::proofs::the_first_failure_waits_the_first_wait`); Each further failure doubles the wait, up to the longest (`harness bitmagnet_common::backoff::proofs::each_further_failure_doubles_the_wait_up_to_the_longest`)
- **Refused:** 6 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** Level 5 is for the function that says how long. That a follower counts its failures and sleeps that long is only tested. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5 of the function.
- **Architecture:** None. It has no I/O already.
- **Way to L5:** Kani, for every value.
- **Done when:** The harness runs in CI, and a pause of zero and an overflow planted in the code are each refused.

### parquet-publish

What the manifest names is complete and on disk, whenever the power fails.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-parquet/src/publish.rs`, `bitmagnet-rs/crates/bitmagnet-common/src/on_disk.rs`
- **Programs:** `bitmagnet-parquet`
- **Choke points:** Semguard's rule [`parquet-publish`](../../../bitmagnet-rs/.semguard/rules/parquet-publish.dl); `fs::rename\(` only in `bitmagnet-common/src/on_disk.rs`, `bitmagnet-parquet/src/export.rs`, `bitmagnet-search/src/pathsearch/prefix.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4.
- **Specification:** `docs/dev/rust-rewrite/spec/parquet_publish.spock`
- **Evidence:** `model parquet_publish::*`, `driver parquet_publish::*`
- **Evidence from elsewhere:** `test publish_pg::*`: They start the finished program, on a tree that loses what was not synced. Only this owner gives its files a name
- **Runs too, and counts for no level:** `generated parquet_publish_histories`, `generated parquet_versions`
- **Refused:** L2: 12 in the same campaigns; L3: 4 in the same campaigns; 10 bugs planted in the code by [`planted/parquet-publish.toml`](spec/planted/parquet-publish.toml), when somebody starts them
- **Bounds:** The disk keeps what it says it has synced, and renames reach it one directory after another. A small merge takes the place of DuckDB's. CI runs clippy without the feature `duckdb-sort`, so in the code of that feature only the searches in the text apply, and `export.rs` may rename a file in a draft.
- **Missing:** Damage between the first and the last bytes of a file is not noticed.
- **Architecture:** None.
- **Way to L4:** None beyond this.
- **Done when:** It holds now: a file that was not synced can't be named, because that does not compile.
- **Depends on:** [#82](https://github.com/dashed/bitmagnet/issues/82), [#91](https://github.com/dashed/bitmagnet/pull/91)

### parquet-layers

Folding layers of the file search never changes an answer, and a deleted torrent never comes back.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-parquet/src/layers.rs`, `bitmagnet-rs/crates/bitmagnet-parquet/src/small_fold.rs`
- **Programs:** `bitmagnet-parquet`
- **Ways around it:** none known
- **Now:** L1, L2, L3. `parquet_layers.spock` specifies and model-checks the base/delta/tombstone layer algebra and fold invariance, `layers::eval_layers` owns the canonical evaluation shared by `small_fold::merge`, and `generated parquet_layers` verifies that unfolded, folded, and base-merged Parquet files all agree with the algebra.
- **Specification:** `docs/dev/rust-rewrite/spec/parquet_layers.spock`
- **Evidence:** `model parquet_layers::*`, `generated parquet_layers`
- **Refused:** L2: 3 in the same campaigns; 3 bugs planted in the code by [`planted/parquet-layers.toml`](spec/planted/parquet-layers.toml), when somebody starts them
- **About the controls:** Three broken models in `parquet_layers.spock` (`bug_fold_drops_tombstones`, `bug_older_layer_wins`, `bug_delete_does_not_hide_older`) fail the expected-view invariant, and three planted bugs in `layers.rs` / `small_fold.rs` (`planted/parquet-layers.toml`) are caught by `generated parquet_layers`.
- **Bounds:** The Spock model explores all combinations of 2 torrents, 2 versions, and up to 4 layers (base + deltas, with adjacent folds). The Ephyra campaign runs 48 generated histories of 4–10 operations (inserts, recrawls, deletes, reinserts after delete, segment folds, and base merges) over 4 torrents and 3 file-set versions on real Parquet files.
- **Missing:** Nothing for level 3 on in-memory layer folding. External DuckDB SQL merge parity stays covered by the ignored Docker `merge_memory` integration test.
- **Architecture:** Done: extracted canonical `layers::eval_layers`, specified `parquet_layers.spock`, and added Ephyra generated histories against real Parquet files (`generated parquet_layers`) with 3 planted controls.
- **Way to L3:** Spock model checking of layer algebra + Ephyra generated histories comparing the pure algebra against real unfolded, folded, and merged Parquet files.
- **Done when:** Generated layers give the same answer from the definition, the unfolded and the folded files.
- **Depends on:** parquet-publish, [#101](https://github.com/dashed/bitmagnet/issues/101)

### search-answers

Each search for torrents or files gets one answer in time, an error is never an empty page, and a path index that recovered is asked again.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/route.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Choke points:** Semguard's rule [`search-answers`](../../../bitmagnet-rs/.semguard/rules/search-answers.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. Kani proves the pure routing decisions (`after_path_index` and `finish_other`) over every path-index outcome (`None`, `Served`, `Unsuited`, `Declined(reason)`, `Err`) and every fallback outcome (`Ok` and `Err`): served answers keep their result and `Missing` flags without falling back, path-index and fallback errors never become empty pages, and declined reasons propagate into `Source::Other { fallback }`. The Spock driver and HTTP parity tests check real deadlines, lagging health checks, and recovery.
- **Specification:** `docs/dev/rust-rewrite/spec/search_route.spock`
- **Evidence:** `model search_route::*`, `driver search_route::*`, `harness bitmagnet_service::route::proofs::*`, `test go_parity::recorded::the_file_search_recovers_after_a_failed_fallback`, `test go_parity::recorded::the_torrent_search_uses_the_index_again_after_falling_back`
- **Asks the real server for:** `POST /api/torrents/search`, `POST /api/files/paths/search`, `POST /api/files/search`
- **Proven:** Served path-index answers keep their result and `Missing` flags without falling back; path-index errors fail closed without falling back; `None`, `Unsuited`, and `Declined(reason)` fall back with the exact `Option<Reason>` (`harness bitmagnet_service::route::proofs::every_path_index_outcome_routes_without_hiding_errors`); Fallback answers preserve both result and `Option<Reason>`, and fallback errors never become empty pages (`harness bitmagnet_service::route::proofs::every_fallback_outcome_keeps_its_reason_and_never_hides_errors`)
- **Refused:** L2: 14 in the same campaigns; L3: 10 in the same campaigns; 4 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 1 bugs planted in the code by [`planted/files.toml`](spec/planted/files.toml), when somebody starts them
- **About the controls:** Kani planted-bug controls in `kani_controls.py` refuse falling back after a path-index error, dropping a declined reason, dropping `Missing` flags on a served answer, and clearing `fallback` on `Source::Other`. `planted/files.toml` covers the live HTTP fallback parity.
- **Bounds:** Kani proves `after_path_index` and `finish_other` over all `PathAnswer` variants, all `Reason` variants, and error variants (`NotConfigured`, `Busy`, `TimedOut`, `Damaged`), checking `Missing::Time` preservation on `Served`. The Spock model and driver cover one or two searches at once; the HTTP parity tests cover real deadlines, lagging health checks, and recovery. Nobody asks the index of files how far behind it is (`known_limit_*`). Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5 on `route.rs`'s pure routing decisions. Outside the proofs: Tokio `timeout_at` enforcement (covered by unit tests, Spock driver, and HTTP parity tests at level 3).
- **Architecture:** Done: `after_path_index` and `finish_other` decide the routing step without I/O.
- **Way to L5:** Kani on `after_path_index` and `finish_other`, for every answer of the index and every error; Spock driver and HTTP tests for deadlines and health recovery.
- **Done when:** The routers that the model refuses are refused by the proof and planted controls as well.

### torrent-reads

Each API request for a torrent, its files or tag suggestions reads one database snapshot, and a failure is never an empty answer.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/catalog.rs`, `bitmagnet-rs/crates/bitmagnet-service/src/catalog/detail.rs`, `bitmagnet-rs/crates/bitmagnet-service/src/catalog/stored_files.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Ways around it:** none known
- **Now:** L3.
- **Evidence:** `generated torrent_parity`, `test go_parity::reads::both_know_the_same_about_a_torrent`
- **Asks the real server for:** `POST /api/torrents/detail`, `POST /api/torrents/files`, `POST /api/torrents/tags/suggest`
- **Refused:** 9 bugs planted in the code by [`planted/reads.toml`](spec/planted/reads.toml), when somebody starts them
- **Bounds:** 300 generated databases with up to four torrents each. Ephyra compares the Rust JSON API with the Go GraphQL server. Rust GraphQL shares the file and tag readers. It has a separate torrent reader.
- **Missing:** The requests only read data. The comparison uses a fixed database for each case. Separate tests cover an unavailable database. A connection lost during a reply and concurrent writes are outside this comparison.
- **Architecture:** None.
- **Way to L3:** Ephyra, against Go's server.
- **Done when:** The bugs in `planted/reads.toml` are noticed.

### queue-job-list

The list of the queue jobs has each job that was asked for once, in the order that was asked for, and counts those of every queue.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/catalog/queue_jobs.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Ways around it:** none known
- **Now:** L3. The real server and Go's give the same answers, and all 8 bugs in `planted/jobs.toml` are noticed.
- **Evidence:** `generated queue_jobs_parity`, `test go_parity::jobs::both_list_the_same_jobs`
- **Asks the real server for:** `POST /api/queue/jobs`
- **Refused:** 7 bugs planted in the code by [`planted/jobs.toml`](spec/planted/jobs.toml), when somebody starts them
- **Bounds:** 300 generated databases with up to 12 jobs and 1,200 requests, on the real servers, beside Go's. Nothing changes between two pages.
- **Missing:** No model, because this only reads. Pages while jobs come and go: a job that changes its place can be on two pages or on none.
- **Architecture:** None.
- **Way to L3:** Ephyra, against Go's server.
- **Done when:** The bugs in `planted/jobs.toml` are noticed.

### counts-over-time

How many jobs and torrents the API says there were in a minute, an hour or a day is what the database has.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/catalog/metrics.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Ways around it:** none known
- **Now:** L3. The real server and Go's give the same answers, and all 12 bugs in `planted/metrics.toml` are noticed.
- **Evidence:** `generated metrics_parity`, `test go_parity::metrics::both_count_the_same`
- **Asks the real server for:** `POST /api/queue/metrics`, `POST /api/torrents/metrics`
- **Refused:** 10 bugs planted in the code by [`planted/metrics.toml`](spec/planted/metrics.toml), when somebody starts them
- **Bounds:** 300 generated databases with up to 12 jobs and 12 torrents, and 1,200 requests for each of the two, on the real servers, beside Go's. Torrents are counted for eight days at the most, which Go does not limit, and for one request at a time. Whoever waits too long for that hears `busy`.
- **Missing:** No model, because this only reads. That torrents are counted for one request at a time is checked by unit tests only.
- **Architecture:** None.
- **Way to L3:** Ephyra, against Go's server.
- **Done when:** The bugs in `planted/metrics.toml` are noticed.

### file-search

A search for files or paths shows what the indexes and the database have, each file once and in the order that was asked for, and says so if more files match than it can show.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/files.rs`, `bitmagnet-rs/crates/bitmagnet-service/src/file_index.rs`, `bitmagnet-rs/crates/bitmagnet-search-serve/src/composer.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Ways around it:** none known
- **Now:** L3. The comparison with Go runs against both servers. The [file search tests](https://github.com/dashed/bitmagnet/actions/runs/51926049164/job/160555856804) detected the original 12 planted faults, with 13 failures matching the predictions.
- **Evidence:** `generated file_search_parity`, `test go_parity::files::both_find_the_same_files`, `test go_parity::recorded::the_file_search_recovers_after_a_failed_fallback`
- **Asks the real server for:** `POST /api/files/search`, `POST /api/files/paths/search`, `POST /api/files/paths/suggest`
- **Refused:** 11 bugs planted in the code by [`planted/files.toml`](spec/planted/files.toml), when somebody starts them
- **Bounds:** 300 generated databases with up to four torrents, some more that only the indexes still know, and four searches each, on the real servers, beside Go's. The two indexes are stand-ins that have the generated files. A search can show 500 files, and eight in this comparison. A separate test uses two requests from the React client on one database. It compares healthy pages with Go and the files after a fallback with the stored rows. The path index still reports that it is healthy.
- **Missing:** No model, because this only reads. What happens when an index is slow or away belongs to `search-answers`. What the real indexes find is not compared here.
- **Architecture:** None.
- **Way to L3:** Ephyra, against Go's server.
- **Done when:** The bugs in `planted/files.toml` are noticed.

### server-health

A server says `up` only of what was up a short time ago, and answers in time, whatever PostgreSQL and the other servers do.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-service/src/health.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Ways around it:** none known
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/health.spock`
- **Evidence:** `model health::*`, `driver health::*`
- **Refused:** L2: 6 in the same campaigns; 6 bugs planted in the code by [`planted/health.toml`](spec/planted/health.toml), when somebody starts them
- **Bounds:** Two other servers, and up to five faults in a run of 60 steps. The clock stands still while the real code works.
- **Missing:** The time that the program itself needs, as when the processor is busy.
- **Architecture:** None.
- **Way to L3:** Spock takes the steps with the real check, on a real PostgreSQL behind a relay.
- **Done when:** The bugs in `planted/health.toml` are noticed, those of the old check among them.

### search-pages

The pages of a torrent search neither skip nor repeat a torrent while nothing changes, and they are the same on both ways to them.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-search-query/src/search.rs`, `bitmagnet-rs/crates/bitmagnet-search-query/src/order.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`
- **Choke points:** Semguard's rule [`search-pages`](../../../bitmagnet-rs/.semguard/rules/search-pages.dl)
- **Ways around it:** none known
- **Now:** L3.
- **Evidence:** `test bitmagnet_search_query::search::both_ways::*`, `generated both_ways_pg`
- **Refused:** 3 bugs planted in the code by [`planted/search-pages.toml`](spec/planted/search-pages.toml), when somebody starts them
- **Bounds:** PostgreSQL's own search for up to 14 torrents, whose values are few, so that many are equal. Torznab's query has the same order, and is not a part of it.
- **Missing:** A client that reads the real server page by page, while the database and the index change. For the index alone there is one, see [path-index-order](#path-index-order).
- **Architecture:** None.
- **Way to L3:** Spock updates the database while a client reads the real server page by page.
- **Done when:** An order without the last key is refused, for PostgreSQL and for the index.

### second-statement

A read with two statements gets the first answer that comes and leaves neither running, and slow reads don't take the connections from each other.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-db/src/racer.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-graphql`, `bitmagnet-torznab`
- **Ways around it:** Whoever takes a connection of the same pool by other means. Then the kept one can be missing. `Racer::beside` makes a pool that nobody else has.
- **Now:** L1, L2, L3, L5. The JSON API and the GraphQL server find each page of PostgreSQL's own search with it, and Torznab the newest hits of its search for words. That both statements have the same answer is a part of [search-pages](#search-pages) and of [newest-hits](#newest-hits). Kani proves the pool connection split for every pool size, the post-first-error resolution rule (a succeeding second statement wins, and two failures return the first error as `NoAnswer`), and exact metric counter attribution for every `Second` outcome.
- **Specification:** `docs/dev/rust-rewrite/spec/two_statements.spock`
- **Evidence:** `model two_statements::*`, `driver two_statements::*`, `harness bitmagnet_db::racer::proofs::*`
- **Runs too, and counts for no level:** `test racer_pg::*`
- **Proven:** Every pool size splits into primary reads and second statements with `reads + second == connections`, reserving 1 for second statements if and only if `connections > 1` (`harness bitmagnet_db::racer::proofs::connection_split_keeps_one_for_second_statements_whenever_possible`); After a first-statement error, a succeeding second statement wins (`Second::Won`), while a second error returns the first error (`Second::NoAnswer`) (`harness bitmagnet_db::racer::proofs::first_error_returns_second_answer_or_keeps_first_error`); Each of the four `Second` outcomes increments only its own metric counter label (`harness bitmagnet_db::racer::proofs::each_second_outcome_increments_only_its_own_counter`)
- **Refused:** L2: 10 in the same campaigns; 4 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI; 8 bugs planted in the code by [`planted/two-statements.toml`](spec/planted/two-statements.toml), when somebody starts them
- **About the controls:** Kani planted-bug controls in `kani_controls.py` refuse omitting the reserved second-statement connection, starving reads on a single-connection pool, returning the second error on double failure, and misreporting a second-statement win as lost. `planted/two-statements.toml` covers async cancellation, timeouts, and PostgreSQL statement settings.
- **Bounds:** Kani proves `split_connections` for every `usize` pool size, `resolve_after_first_error` for every outcome/error pair, and `SecondEnds` for all four `Second` variants. The Spock model and driver check three reads and up to three connections with lock-controlled statements. That both statements have the same answer is up to whoever writes them. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Nothing for level 5 on the pure connection split, race error resolution, and outcome counters. Outside the proofs: async Tokio `select!`, PostgreSQL `pg_cancel_backend` loops, and connection-pool semantics (covered at level 3 by `driver two_statements::*`, `test racer_pg::*`, and `planted/two-statements.toml`).
- **Architecture:** Done for the pure decisions: connection splitting and first-error resolution are pure functions proven in Kani.
- **Way to L5:** Kani on the pure connection-split, error-resolution, and counter functions; Spock driver and live-PG tests on async cancellation.
- **Done when:** The connection split keeps one connection for second statements iff the pool has more than one, a second success wins after a first error, double failure keeps the first error, and planted bugs break both proofs and tests.

### silent-connections

A connection on which PostgreSQL no longer answers soon loses its place in the pool, and whoever waits for one gets on or hears in time that there is none.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-db/src/connection.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-dht-crawler-app`, `bitmagnet-processor`, `bitmagnet-queue`, `bitmagnet-search-serve`, `bitmagnet-torznab`
- **Choke points:** `\breturn_to_pool\(` only in `bitmagnet-db/src/connection.rs`
- **Ways around it:** Whoever takes a connection from sqlx's pool itself: sqlx asks it without a limit when it comes back, and its place can be lost for good. `bitmagnet-rs/checks/pool_calls.txt` lists those callers.
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/silent_connections.spock`
- **Evidence:** `model silent_connections::*`, `driver silent_connections::*`
- **Runs too, and counts for no level:** `test connections_pg::*`
- **Refused:** L2: 6 in the same campaigns; L3: 1 in the same campaigns; 4 bugs planted in the code by [`planted/silent-connections.toml`](spec/planted/silent-connections.toml), when somebody starts them
- **Bounds:** Up to three connections and three callers, and ten connections in a test. A connection counts as silent after two seconds.
- **Missing:** All waits for PostgreSQL that don't go through this crate.
- **Architecture:** A type `Pool` that alone gives out connections, so that a program can't take one from sqlx.
- **Way to L4:** The compiler: sqlx takes no `Pool` in place of its own.
- **Done when:** Outside of `bitmagnet-db` no program names `PgPool`.
- **Depends on:** [#304](https://github.com/dashed/bitmagnet/issues/304)

## Queue

### silent-claims

Whatever moment of a job PostgreSQL falls silent at, the poll ends, no connection is lost, the job is settled or free again, and the worker says that it is done only if it is.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-queue/src/claim.rs`, `bitmagnet-rs/crates/bitmagnet-db/src/bounded/resting.rs`
- **Programs:** `bitmagnet-processor`, `bitmagnet-queue`
- **Choke points:** `\.rest\(\)` only in `bitmagnet-db/src/write.rs`, `bitmagnet-queue/src/claim.rs`
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. Kani proves `resting.rs` never returns a timed-out or silent connection to the pool and always spawns a bounded rollback or closes on drop, and proves `claim.rs`'s actual `resolve_claim_work` / `settled_outcome` / `SettledOutcome::reported_retries` reporting path takes back the start note iff a note existed and `held.end` did not commit, never reports a settled outcome on a failed, timed-out, cancelled, cut-short, or `CommitUnknown` claim end, reports `Processed` iff `held.end` confirmed `COMMIT` of `Settlement::Processed` on an active claim, and preserves the stored retry count on abstention. Every path in `Claimed::work` executes the proven fields (`take_back_note`, `report`, and `reported_retries` via `into_worked`), with no advisory or ignored proof fields, and `queue_pg::claim_reporting::*` exercises both `process_torrent` and `process_torrent_batch` through lost-commit-reply proxy, timeout, cancellation, and two-consumer conflict regressions.
- **Specification:** `docs/dev/rust-rewrite/spec/silent_claims.spock`
- **Evidence:** `model silent_claims::*`, `driver silent_claims::*`, `harness bitmagnet_db::bounded::resting::proofs::*`, `harness bitmagnet_queue::claim::proofs::*`
- **Runs too, and counts for no level:** `test worker_pg::resting::*`
- **Proven:** A timed-out or silent `go_on` or `roll_back` always closes the connection instead of returning it to the pool. (`harness bitmagnet_db::bounded::resting::proofs::resting_go_on_and_rollback_never_return_silent_connection_to_pool`); Dropping a `Resting` transaction with a held connection always spawns a bounded rollback in a Tokio runtime or closes it immediately without one. (`harness bitmagnet_db::bounded::resting::proofs::resting_drop_closes_or_spawns_bounded_rollback_for_every_held_connection`); Whenever a claim is cut short or `held.end` fails, times out, hits a lost `COMMIT` reply (`CommitUnknown`), or is cancelled, `resolve_claim_work` takes back the start note iff one existed and never reports a settled or paused outcome. (`harness bitmagnet_queue::claim::proofs::unconfirmed_or_cut_short_claim_takes_back_note_and_never_reports_settled`); `resolve_claim_work` and `settled_outcome` report `Processed` iff `held.end` confirmed `COMMIT` of `Settlement::Processed` on an active claim, and map every committed settlement variant to its exact reported outcome. (`harness bitmagnet_queue::claim::proofs::committed_claim_reports_exact_settlement_outcome_only_after_commit`); `SettledOutcome::reported_retries` restores the unchanged stored retry count for every committed abstention and keeps the active run retry count for `Processed`, `RetryScheduled`, and `Failed`. (`harness bitmagnet_queue::claim::proofs::abstained_settlement_preserves_stored_retries_and_settled_reports_run_retries`)
- **Assumed:** `Held::end` bounds settlement with `STEP`, maps `CommitError::Unknown` to `ClaimEnd::CommitUnknown`, and consumes `Held` (`Resting`) by value before `Claimed::work` returns (`bitmagnet-rs/crates/bitmagnet-queue/src/claim.rs::Held`, watched by `driver silent_claims::three_silences_at_the_settle`, `driver silent_claims::three_silences_at_the_commit`, `planted/silent-claims.toml: a settle waits for as long as it takes`); `BoundedTransaction::commit` returns `CommitError::Unknown` and closes the connection on any unanswered or ambiguous `COMMIT`, returning it to the pool only on confirmed commit or explicit refusal (`bitmagnet-rs/crates/bitmagnet-db/src/bounded.rs::BoundedTransaction`, watched by `test bounded_pg::a_commit_without_an_answer_is_unknown`, `test bounded_pg::a_commit_that_is_answered_with_unknown_is_unknown`, `driver silent_claims::three_silences_at_the_commit`); `Connection::drop` bounds `return_to_pool` with `ANSWERS_WITHIN` when in order and detaches/closes the connection immediately otherwise (`bitmagnet-rs/crates/bitmagnet-db/src/connection.rs::Connection`, watched by `planted/silent-claims.toml: the connection of a claim comes back for as long as it takes`, `driver silent_claims::three_silences_on_the_way_back`)
- **Refused:** L2: 4 in the same campaigns; L3: 2 in the same campaigns; 3 bugs planted in the code by [`planted/silent-claims.toml`](spec/planted/silent-claims.toml), when somebody starts them; 9 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Nine Kani controls in `kani_controls.py` (`3 RESTING + 6 CLAIM_SILENCE`) mutate `go_on_fate`, `rollback_fate`, and `drop_fate` in `resting.rs` plus the production reporting, retry-preservation, and start-note take-back paths (`resolve_claim_work`, `settled_outcome`, `SettledOutcome::reported_retries`) in `claim.rs`; all nine are refuted for the predicted assertion, alongside the eight planted bugs in `planted/silent-claims.toml` (including reporting a lost `COMMIT` reply as `Processed`, caught by unit, live-PG proxy for both table and `process_torrent_batch` settlements, and Spock driver regressions).
- **Bounds:** Spock and driven runs test one worker with three connections, three jobs, and six cases for a poll (silence at one of five points). Kani proves `resting.rs` connection disposal (`go_on_fate`, `rollback_fate`, `drop_fate`) across all boolean inputs, and proves `claim.rs` post-`held.end` note take-back, exact reported outcome (`resolve_claim_work`, `settled_outcome`), and abstention retry-count preservation (`SettledOutcome::reported_retries`) across all four `WorkPhase` paths, all four `ClaimEnd` outcomes (`Committed`, `Failed`, `CommitUnknown`, `Cancelled`), all five `Settlement` variants, and all `u32` retry counts. `Claimed::work` consumes `Held` (and `Resting`) by value, so connection disposal after `go_on` and on `COMMIT`/pool return is owned by `bitmagnet-db` (`bounded.rs`, `connection.rs`), not `claim.rs`. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** The Spock `silent_claims` driver drives `process_torrent` only (though `process_torrent_batch` shares `Claimed` and `Resting` and is covered on PostgreSQL by `queue_pg::claim_reporting::batch_worker_lost_commit_reply_and_timeout_report_exact_outcome_and_atomic_state`). Async socket/PostgreSQL I/O, `BoundedTransaction::commit`'s `CommitError::Unknown` classification, and `Connection::drop`'s bounded `return_to_pool` stay at level 3 (`driver silent_claims::*`, `worker_pg::resting::*`, `bounded_pg`, `queue_pg::claim_reporting::*`, and `planted/silent-claims.toml`).
- **Architecture:** Done: `Resting` owns resting connection disposal (`go_on_fate`, `rollback_fate`, `drop_fate`), and `Claimed::work` routes every exit path through `resolve_claim_work` + `into_worked` so start-note take-back, reported worker outcomes, and abstention retry-count preservation are directly driven by Kani-proven code.
- **Way to L5:** Zero-stub Kani proofs and controls on `resting.rs` and `claim.rs` paired with Spock model/driver, unit reporting regressions, and live PostgreSQL resting and commit-proxy tests for both queue workers.
- **Done when:** A mutation that leaks a silent resting connection to the pool, skips taking back the start note on an unconfirmed settle, charges an abstained job a retry, or reports completion on a lost commit reply, timeout, cancellation, cut-short claim, or abstention is refused by Kani and by the runtime regressions.

## Search and storage

### path-index-order

Equal torrents keep their order in the path index and in the main index when a torrent is written again or files are merged.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-search/src/best.rs`
- **Programs:** `bitmagnet-search`
- **Choke points:** Semguard's rule [`path-index-order`](../../../bitmagnet-rs/.semguard/rules/path-index-order.dl); `\bTopDocs\b` only in tests
- **Ways around it:** none known
- **Now:** L1, L2, L3, L5. The drivers run both real indexes in memory, and the model checks up to 30 rewrites/merges across 126 distinct states. Kani proves the Tantivy-free core (`turn`, `compact_best`, `in_doubt_window`) directly over `best.rs` with 5 mutation controls in `kani_controls.py`.
- **Specification:** `docs/dev/rust-rewrite/spec/path_pages.spock`
- **Evidence:** `model path_pages::*`, `driver path_pages::*`, `harness bitmagnet_search::best::proofs::*`
- **Evidence from elsewhere:** `generated path_scores`: It searches as the server does, and this owner sorts what is found. The same text comes in the order of the info hashes, although its scores differ in their last bits
- **Runs too, and counts for no level:** `test follow_pg::cases::a_torrent_that_is_written_again_keeps_its_place_in_the_path_index`
- **Proven:** `turn` reverses ascending values, preserves descending values, and is an involution for every `u64` (`harness bitmagnet_search::best::proofs::turn_orders_descending_and_ascending_and_is_its_own_inverse`); `compact_best` keeps every document at or above the `limit`-th rank including every tie at the cutoff so IDs decide later (`harness bitmagnet_search::best::proofs::compact_best_retains_top_limit_and_every_tie_at_cutoff`); Per-segment `compact_best` followed by merging survivors and compacting again preserves the exact global qualifying set across segments (`harness bitmagnet_search::best::proofs::two_segment_compaction_matches_global_cutoff`); `in_doubt_window` returns the exact tie window `[before..end]` covering the requested page and the exact count of strictly better documents ahead of it (`harness bitmagnet_search::best::proofs::in_doubt_window_isolates_exact_tie_window_for_page`)
- **Assumed:** `page` reads stored IDs for the `in_doubt` window, sorts by `(Reverse(rank), id)`, and skips `page.start - before` taking `page.len()` (`bitmagnet-rs/crates/bitmagnet-search/src/best.rs::page`, watched by `planted/path-order.toml: a later page is read from the first place that is in doubt`, `planted/path-order.toml: a search finds nothing`); `Best::merge_fruits` flattens every segment before running `keep`, and `BestOfSegment` builds `[first, published_at, size]` ranks (`bitmagnet-rs/crates/bitmagnet-search/src/best.rs::Best`, watched by `planted/path-order.toml: only the first file is searched`, `planted/path-order.toml: the newest of the equal ones does not come first`)
- **Refused:** L2: 6 in the same campaigns; L3: 3 in the same campaigns; 6 bugs planted in the code by [`planted/path-order.toml`](spec/planted/path-order.toml), when somebody starts them; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **Bounds:** The drivers have four torrents with one text. The model explores 126 distinct states across 20–30 rewrites and merges. Kani checks all order-types of 4 documents across all three rank fields (`[primary, published_at, size]`), arbitrary page ranges, and all 64-bit values for `turn`. 300 generated indexes have the same text in up to eight files, in which other parts of it are frequent. Scores are rounded to about a thousandth, and two of the same text can still lie on both sides of a step. Relevance changes as the index grows. See [the README](spec/README.md#pages-of-the-path-index).
- **Missing:** An unbounded proof of `select_nth_unstable_by_key` for slices larger than 8 elements and Tantivy's segment collector wiring stay at level 3.
- **Architecture:** Done: `compact_best`, `in_doubt_window`, and `turn` are pure Tantivy-free functions proven with Kani.
- **Way to L5:** Kani on `compact_best`, `in_doubt_window`, and `turn`; Spock model and drivers on both real Tantivy indexes.
- **Done when:** A limit that is applied before the IDs are compared is refused by the proof.

### torznab-pages

Each Torznab page comes from one snapshot or ends in an error. For a fixed query and page size, consecutive pages neither skip nor repeat a matching row while the result set and its order stay the same.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-torznab/src/pg.rs`, `bitmagnet-rs/crates/bitmagnet-torznab/src/service.rs`
- **Programs:** `bitmagnet-torznab`
- **Ways around it:** None known.
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/torznab_feed.spock`
- **Evidence:** `model torznab_feed::*`, `driver torznab_feed::*`
- **Runs too, and counts for no level:** `generated feed_parity`
- **Refused:** L2: 11 in the same campaigns; 1 bugs planted in the code by [`planted/torznab-feed.toml`](spec/planted/torznab-feed.toml), when somebody starts them
- **Bounds:** One client, four torrents with two dates, pages of two, and up to three changes. 240 histories with the real server. 5,000 generated requests beside Go, on 700 torrents.
- **Missing:** One torrent can have several matching content rows. An insert, deletion or reclassification can shift a row across a page boundary. Ranked searches have the limit described in newest-hits. The checks do not measure latency on a large database.
- **Architecture:** None.
- **Way to L3:** None beyond this.
- **Done when:** It holds now: a server that always sends an empty feed is refused, and so is the old order.

### torznab-readable

Whatever text is in the database, the feed is XML that a strict parser reads, and it reads back every character that XML can have.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-torznab/src/xml/writer.rs`
- **Programs:** `bitmagnet-torznab`
- **Choke points:** `<\?xml version` only in `bitmagnet-torznab/src/xml/writer.rs`
- **Ways around it:** none known
- **Now:** L3, L4.
- **Evidence:** `generated feed_text`, `test bitmagnet_torznab::xml::writer::tests::*`
- **Refused:** 2 bugs planted in the code by [`planted/torznab-feed.toml`](spec/planted/torznab-feed.toml), when somebody starts them
- **Bounds:** 5,000 generated feeds vary the text in each field. A separate test writes all 1,112,064 Unicode scalar values in element text and attributes. The writer escapes each character independently.
- **Missing:** The exhaustive character test uses a fixed order. Only the generated feeds vary the text around each character.
- **Architecture:** None.
- **Way to L4:** None beyond this.
- **Done when:** It holds now: without one of the escapes, or with a control character as it is, a test fails.

### file-count

How many files a torrent has is one answer for all: the number saved with it, else that of its summary, else the length of its list.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-search-query/src/files.rs`
- **Programs:** `bitmagnet-torznab`
- **Ways around it:** none known
- **Now:** L3. **A deliberate difference from Go**, whose feed shows the length of the list, and nothing without one. An older list can lack files, and a torrent with too many files has a number and no list. The comparison with Go allows a different number only where ours is what this rule says and Go's is the length of the list.
- **Evidence:** `test files_pg::*`
- **Evidence from elsewhere:** `generated feed_parity`: The feed as a whole, beside Go's. Each item has the number of files that this owner gave it
- **Refused:** 2 bugs planted in the code by [`planted/file-count.toml`](spec/planted/file-count.toml), when somebody starts them
- **Bounds:** Every combination of a saved number, a summary and a list, each of them also empty, 0 or damaged. The feeds are compared for 5,000 generated requests about 701 torrents.
- **Missing:** A client that sees a list and a number that differ gets no hint why. The JSON API and GraphQL still decide this by themselves.
- **Architecture:** The JSON API takes the number from here.
- **Way to L3:** None beyond this.
- **Done when:** No other place chooses between the three numbers.

### newest-hits

If a search for words has more hits than are ranked, all its pages come from the same newest ones, and a page behind them is an error and not the end.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-search-query/src/newest.rs`
- **Programs:** `bitmagnet-torznab`
- **Ways around it:** none known
- **Now:** L1, L2, L3. **A deliberate difference from Go**, which ranks every hit, however long that takes. Two statements find the newest hits, one from the words and one from the dates, and the first answer counts.
- **Specification:** `docs/dev/rust-rewrite/spec/torznab_newest.spock`
- **Evidence:** `model torznab_newest::*`, `driver torznab_newest::*`, `generated newest_pg`, `generated newest_pg_large`
- **Refused:** L2: 13 in the same campaigns; 8 bugs planted in the code by [`planted/torznab-newest.toml`](spec/planted/torznab-newest.toml), when somebody starts them
- **Bounds:** The model and the driver have four torrents, of which two or three are ranked. 400 generated sets are compared with a search that ranks everything, and 12 sets with 9,999, 10,000 or 10,001 hits.
- **Missing:** A search stays slow if PostgreSQL finds many torrents with the word and none of them passes the filter: neither statement can stop early then. How long a search takes in a large database is in no check.
- **Architecture:** None.
- **Way to L3:** None beyond this.
- **Done when:** It holds now: a search that filters after the cut is refused, and so is an empty page behind the ranked hits.

## Importer

### import-lines

The bytes of an import become the same lines wherever a piece of them ends, and no more than one line is held.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-import-lines/src/lib.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-importer`
- **Ways around it:** none known
- **Now:** L1, L5. Taking one byte at a time makes the pieces irrelevant. CI checks theorems about the crate's translation, for texts and lines of any length: each line comes out once, in order and with its newline, no more is held than the limit, and where a piece ends makes no difference. They rest on Charon and Aeneas, which nothing proves. A test compares the lines of every text of up to seven bytes with the standard library's.
- **Specification:** `bitmagnet-proofs/ImportLines/Spec.lean`
- **Evidence:** `proof bitmagnet_import_lines.a_line_comes_out_with_its_newline`, `proof bitmagnet_import_lines.no_more_is_held_than_the_limit`, `proof bitmagnet_import_lines.the_lines_are_those_of_the_text`, `proof bitmagnet_import_lines.where_a_piece_ends_does_not_matter`
- **Proven:** Each line of a text comes out once and in order, as it is or as one that is too long, and so does what comes after the last newline (`proof bitmagnet_import_lines.the_lines_are_those_of_the_text`); A line comes out as soon as its newline is there, and nothing comes out before (`proof bitmagnet_import_lines.a_line_comes_out_with_its_newline`); No more bytes are held than the limit of a line, whatever has come so far (`proof bitmagnet_import_lines.no_more_is_held_than_the_limit`); Two pieces of a text give the lines that they give together (`proof bitmagnet_import_lines.where_a_piece_ends_does_not_matter`)
- **Refused:** 3 bugs planted in the code by [`planted/import-check.toml`](spec/planted/import-check.toml), when somebody starts them
- **About the controls:** CI plants three bugs in the crate and translates it again, and Lean refuses the proofs. A test has to notice each of them too.
- **Bounds:** The theorems have none.
- **Missing:** Outside of the proof: the loop that reads the pieces and hands over their bytes. A test starts the real command for that.
- **Architecture:** None: it is a crate of its own without dependencies.
- **Way to L5:** Aeneas on that crate.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, and planted bugs in the crate each break one.
- **Depends on:** [#40](https://github.com/dashed/bitmagnet/issues/40)

### import-books

The books of an import count each line as what has become of it, and whoever goes on from the line that they name leaves out none that waits or is unknown.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-import-lines/src/books.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-importer`
- **Ways around it:** none known
- **Now:** L1, L5. The books keep only counts, the numbers of the lines that wait, and the first unknown one. CI checks theorems about their translation, for every history of an import: the counts are those of the lines, and the line to go on from is the first one that waits or is unknown. They rest on Charon and Aeneas, which nothing proves. A test goes through every history of up to five steps.
- **Specification:** `bitmagnet-proofs/ImportLines/Spec/Fates.lean`
- **Evidence:** `proof bitmagnet_import_lines.books.*`
- **Proven:** The counts of saved, refused and unknown lines are those of the lines, and so is the number of the next one (`proof bitmagnet_import_lines.books.the_counts_are_those_of_the_lines`); Each line before the one to go on from had nothing to save, or was saved or refused (`proof bitmagnet_import_lines.books.going_on_leaves_no_line_out`); The line to go on from waits, is unknown, or has not been read (`proof bitmagnet_import_lines.books.going_on_begins_as_late_as_it_can`)
- **Refused:** 2 bugs planted in the code by [`planted/import-saves.toml`](spec/planted/import-saves.toml), when somebody starts them
- **About the controls:** CI plants two bugs in the books and translates them again, and Lean refuses the proofs. A test has to notice each of them too.
- **Bounds:** A history has at most `usize::MAX - 2` steps, and no more lines end than wait.
- **Missing:** Outside of the proof: that the importer tells the books what is so. The model `import_saves` and its driver are about that.
- **Architecture:** None: the books are a crate without dependencies, with the lines.
- **Way to L5:** Aeneas on that crate.
- **Done when:** The pinned slean toolchain accepts the proofs in CI, and planted bugs in the crate each break one.
- **Depends on:** [#40](https://github.com/dashed/bitmagnet/issues/40)

### import-record

A line of an import becomes the torrent that Go makes of it, or is refused with a reason that names the field.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-importer/src/record.rs`, `bitmagnet-rs/crates/bitmagnet-importer/src/json.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-importer`
- **Choke points:** `\bitem: Item \{` only in `bitmagnet-importer/src/record.rs`
- **Ways around it:** none known
- **Now:** L3. The comparison sends generated lines through Go and `Record::read`. It checks the resulting torrent or a permitted refusal. Cases which allow one reader to accept more are listed in the test.
- **Evidence:** `generated import_line`
- **Refused:** 2 bugs planted in the code by [`planted/import-check.toml`](spec/planted/import-check.toml), when somebody starts them
- **Bounds:** 20,000 generated lines per run. These exercise record conversion before the database write.
- **Missing:** The generator omits some input shapes, including repeated episode fields. Agreement cannot identify mistakes common to both readers.
- **Architecture:** None: `Record::read` is the only way to an item.
- **Way to L3:** Ephyra, against the running Go code.
- **Done when:** The comparison must fail when Rust refuses every torrent or treats the Go zero time as a publication date. Direct record tests also exercise refused inputs.
- **Depends on:** [#40](https://github.com/dashed/bitmagnet/issues/40)

### import-saves

The importer counts confirmed saves, refusals and unknown outcomes separately. Its restart line skips no unfinished or unknown work.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-importer/src/import.rs`, `bitmagnet-rs/crates/bitmagnet-importer/src/save.rs`, `bitmagnet-rs/crates/bitmagnet-importer/src/rows.rs`
- **Programs:** `bitmagnet-api`, `bitmagnet-importer`
- **Ways around it:** none known
- **Now:** L1, L2, L3. The command line and `POST /import` use the same save operation. It leaves an unanswered commit unknown. Retrying it automatically could overwrite a later change. Blank lines and lines before the requested start have no save outcome. A stop can leave work unfinished.
- **Specification:** `docs/dev/rust-rewrite/spec/import_saves.spock`
- **Evidence:** `model import_saves::import_saves`, `model import_saves::one_importer_*`, `model import_saves::bug_*`, `driver import_saves::*`, `test import_pg::cases::*`
- **Refused:** L2: 5 in the same campaigns; L3: 3 in the same campaigns; 15 bugs planted in the code by [`planted/import-saves.toml`](spec/planted/import-saves.toml), when somebody starts them
- **About the controls:** Five model changes must break their named checks. Three driver changes must disagree with the model when the importer refuses everything or confuses success with a missing reply.
- **Bounds:** The main model has two importers, two torrents, groups of two lines and one fault. Two more models use one importer with five lines in groups of two or four lines in one group. Each PostgreSQL driver runs 100 histories and exercises all eight actions. Separate integration tests include a file of 1,250 lines, an interrupted client and a lost commit reply.
- **Missing:** The model omits a valid line whose torrent is held past the deadline. A database test covers the refusal and manual retry. Check these refusals separately when resuming. The importer limits how many reasons it prints. It cannot determine the outcome of an unanswered commit.
- **Architecture:** Both callers save through `import`.
- **Way to L3:** Spock drives the shared importer on PostgreSQL. Separate tests check the verdict and the saved rows.
- **Done when:** Require successful saves as well as refusals. An unanswered commit must remain unknown and must not trigger an automatic retry.
- **Depends on:** import-books, every-change-asks

## Web app

### webui-answers

A page never shows an old answer as if it were the one to its question, and never waits forever.

- **Owner:** `webui-react/src/api/choose.ts`, `webui-react/src/api/client.ts`, `webui-react/src/api/questions.ts`, `webui-react/src/api/hooks.ts`
- **Programs:** `webui-react`
- **Ways around it:** A page that asks by itself. ESLint refuses `fetch`, React Query and the generated types outside `src/api`, and `src/api/bypass.test.ts` tries each of these. Someone could still switch the rule off for a line.
- **Now:** L1, L2, L3. One client serves all pages. It cancels requests with no listeners, limits their duration and asks again after a change, whatever its outcome. The client keeps its choice of API for the life of the mounted page. A valid trial saved in this browser overrides the choice served by Go or by the Rust API’s optional React directory. By default, an empty operation list leaves every operation on GraphQL. With `--react-json`, the Rust API requires an empty list and selects JSON for every operation the build supports. Only the client knows which names this build supports. It sends a change once and continues only while the server reports a smaller positive remainder. A lost reply leaves the result unknown, or partial if an earlier part was confirmed.
- **Specification:** `docs/dev/rust-rewrite/spec/webui_question.spock`
- **Evidence:** `model webui_question::*`, `driver webui_question::*`
- **Refused:** L2: 10 in the same campaigns; L3: 11 in the same campaigns
- **Bounds:** One page and one change at a time. The GraphQL model covers 3 questions and 4 requests. The model with both APIs covers 3 questions, 3 requests and a remaining count of at most 2. The progress check covers 2 questions, 4 requests and a remaining count of at most 1. The real client runs 100 histories of 40 steps and 20 focused on changes in parts. The model takes the operation list as input before requests start. It omits page delivery, browser storage and answer contents. The separate `react_program_pg` test checks the entry page and chunks with the mount off and on, including GraphQL, mixed and JSON selections, a return to GraphQL and rejected settings. It does not run JavaScript in a browser.
- **Missing:** Two pages with the same question at once. A change that the server makes only after the app has given up on it and asked again: the page says that this can be, but doesn't show it.
- **Architecture:** None.
- **Way to L3:** None beyond this.
- **Done when:** It holds now, for one page.
- **Depends on:** [#41](https://github.com/dashed/bitmagnet/issues/41)

## Every program

### settings

A program takes all its settings at the start, or ends there and names one that is bad, without showing its value.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-common/src/settings.rs`
- **Programs:** `bitmagnet-parquet`
- **Choke points:** Semguard's rule [`settings`](../../../bitmagnet-rs/.semguard/rules/settings.dl)
- **Ways around it:** All other programs. The rule in `.semguard/rules/settings.dl` names the files that still read the environment by themselves.
- **Now:** L1, L2, L3.
- **Specification:** `docs/dev/rust-rewrite/spec/program_settings.spock`
- **Evidence:** `model program_settings::*`, `driver program_settings::*`
- **Refused:** L2: 6 in the same campaigns; L3: 2 in the same campaigns
- **Bounds:** Two settings, each with five kinds of values, as a variable and as a flag. The driver starts the real program. What it then does with a good value is in tests of its own.
- **Missing:** The other programs. A parser of clap may repeat a bad value of up to three characters.
- **Architecture:** The other programs move in one after the other, each with the list of its settings.
- **Way to L3:** The same model and driver for each program.
- **Done when:** The rule names no file but the owner's, and the driver runs with every program.
- **Depends on:** [#272](https://github.com/dashed/bitmagnet/issues/272)

## Storage optimization

### storage-opt-file-filter

Same-file `(extension, [min_size, max_size])` existence summaries never emit a false definitive answer, never fall back unnecessarily on an admitted finite partition, never decide definitively on incomplete or stale evidence, and restore the exact full-list outcome on fallback.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-storage-opt/src/file_filter.rs`
- **Programs:** `bitmagnet-storage-opt`
- **Choke points:** Semguard's rule [`storage-opt-accounting`](../../../bitmagnet-rs/.semguard/rules/storage-opt-accounting.dl)
- **Ways around it:** none known
- **Now:** L1, L3, L5. Pure canonical semantics and tri-state partition occupancy decisions live in `bitmagnet-storage-opt::file_filter`. Eleven Lean 4 theorems verified under pinned `slean` prove tri-state soundness, exact fallback equivalence across all six file-list states (`KnownComplete`, `AbsentByPolicy`, `Partial`, `Stale`, `Missing`, `Damaged`), completeness (no unnecessary fallback for arbitrary valid finite partitions), lower-bound sufficiency and minimality of per-extension maximum (`Option Nat`), and the `2^|D|` exact range-query lower bound via singleton queries. Ephyra runs 2,000 randomized differential cases against the executable Lean 4 oracle (`file-filter-oracle`) covering all six list states, all three summary freshness states, Unicode paths, empty extensions, duplicate paths/indices, and out-of-domain sizes. Four Kani harnesses prove the real Rust bitmask decision, completeness/freshness guards, same-file coupling, and lower-bound summary directly. The companion `minimax.rs` module exhaustively cross-checks all Bell(8) = 4,140 set partitions across 38,154,240 `(design, subset, interval)` cases with zero incorrect definitive answers and zero unnecessary fallbacks. Lean theorems give no separate L2 claim here because CI checks no Lean-model mutation control.
- **Specification:** `bitmagnet-lean/Bitmagnet/StorageOpt/FileFilter.lean`
- **Evidence:** `theorem Bitmagnet.StorageOpt.FileFilter.*`, `generated storage_opt_file_filter_lean`, `harness bitmagnet_storage_opt::file_filter::proofs::*`
- **Proven:** Every definitive `Yes`/`No` bitmask summary decision matches the full scan and `Unknown` occurs only when two subsets sharing the summary disagree (`harness bitmagnet_storage_opt::file_filter::proofs::bitmask_tri_state_is_sound_and_never_falls_back_unnecessarily`); Non-complete file lists and stale or absent summaries never yield a definitive `Yes`/`No` decision (`harness bitmagnet_storage_opt::file_filter::proofs::guarded_summary_never_decides_definitively_on_incomplete_or_non_current`); Same-file matching never combines an extension from one file with a size from another file (`harness bitmagnet_storage_opt::file_filter::proofs::same_file_coupling_rejects_cross_file_extension_and_size_combination`); Per-extension maximum size plus absent state answers every lower-bound query identically to a full scan (`harness bitmagnet_storage_opt::file_filter::proofs::lower_bound_max_summary_matches_full_scan`)
- **Refused:** 4 bugs planted in the code by [`planted/storage-opt.toml`](spec/planted/storage-opt.toml), when somebody starts them; 5 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Five planted-bug controls in `planted/storage-opt.toml` (combining two files across extensions/sizes, always falling back, suppressing a legitimate `Yes`, deciding definitively on incomplete evidence, and missing noncontiguous partitions) and five Kani planted-bug controls in `kani_controls.py` verify that each defect class fails for its intended reason.
- **Bounds:** Lean 4 theorems quantify over arbitrary finite partitions, size lists, and intervals. Kani harnesses verify arbitrary valid partitions of `{1..=8}`, arbitrary 8-bit subsets and nonempty intervals, all five non-complete evidence statuses and three freshness states, two arbitrary files with 64-bit sizes for same-file coupling, and up to four 64-bit sizes for lower-bound max summaries. Kani and CBMC are trusted, see [the proofs](spec/README.md#proofs-about-the-rust-code-itself).
- **Missing:** Wiring compact summaries into PostgreSQL search storage and measured query-plan benchmarks (tracked in #795, #796, and #793).
- **Architecture:** Done for the pure canonical oracle and bounded minimax synthesis slice; PostgreSQL summary storage integration follows in subsequent #793 slices.
- **Way to L5:** Lean 4 unbounded proofs plus executable Lean oracle conformance via Ephyra and Kani implementation proofs on the pure Rust decision kernel.
- **Done when:** All 11 Lean theorems verify cleanly under pinned slean, 2,000 Ephyra Rust-vs-Lean differential cases pass with full branch coverage, all 4 Kani harnesses and all planted-bug controls pass, and the 38,154,240-case minimax experiment verifies zero errors and zero unnecessary fallbacks.
- **Depends on:** [#794](https://github.com/dashed/bitmagnet/issues/794), [#797](https://github.com/dashed/bitmagnet/issues/797)

## Effects system

### effects-runtime

Every effect executes only with granted capabilities, bounded concurrency/permits/dispatches, phase-fenced drain/stop transitions, revalidated retries, exact conservation accounting, and sound clean-exit verdicts.

- **Owner:** `bitmagnet-rs/crates/bitmagnet-effects-core/src/lib.rs`, `bitmagnet-rs/crates/bitmagnet-effects/src/runtime.rs`
- **Programs:** `bitmagnet-processor`, `bitmagnet-queue`
- **Choke points:** Semguard's rule [`effects-chokepoint`](../../../bitmagnet-rs/.semguard/rules/effects-chokepoint.dl)
- **Ways around it:** none known
- **Now:** L1, L2, L3, L4, L5, L6. The pure `EffectKernel` state machine in `bitmagnet-effects-core` owns capability authorization, monotonic attenuation, permit/in-flight/dispatch budgets, lifecycle phase transitions (`Running -> Draining -> Stopped`), retry revalidation, exact fate conservation, and clean-exit verdicts. Aeneas translates it directly to Lean (`EffectsCore/Translated.lean`) where pinned `slean` proves 13 L5 theorems (`Promises.lean`) and 3 L6 forward-simulation/trace-refinement theorems (`Refinement.lean`) against an independent `Nat`-valued abstract specification (`Spec.lean`), alongside 6 bounded symbolic Kani harnesses. `EffectRuntime` wraps the kernel with bracketed cleanup, scoped attenuation, and trace recording; `batch_effects` routes batch job effects through it; and Semguard's `effects-chokepoint` rule prevents bypassing the runtime choke point.
- **Specification:** `docs/dev/rust-rewrite/spec/effects_runtime.spock`, `docs/dev/rust-rewrite/spec/effects_runtime/EffectsRuntime.tla`, `bitmagnet-proofs/EffectsCore/Spec.lean`
- **Evidence:** `model effects_runtime::*`, `inductive effects_runtime::effects_unbounded*`, `chart effects_runtime/*`, `driver effects_runtime::*`, `generated effects_runtime_oracle*`, `test effects_ephyra::*`, `test conformance::*`, `proof bitmagnet_effects_core.*`, `refinement bitmagnet_effects_core.*`, `harness bitmagnet_effects_core::kani_proofs::*`
- **Proven:** `EffectKernel::new` initializes `Running`, empty active set, exact granted capabilities, and zeroed ledger without panic (`proof bitmagnet_effects_core.new_initializes_running_and_empty`); `attenuate_caps` narrows capabilities monotonically (`granted' <= granted & allowed`) and never escalates (`proof bitmagnet_effects_core.attenuate_caps_monotonic`); `submit` never panics/overflows and preserves exact fate conservation (`submitted = in_flight + succeeded + failed + cancelled + denied + uncertain`) (`proof bitmagnet_effects_core.submit_preserves_conservation`); `submit` dispatches only when `granted.contains(spec.required_cap)` (`proof bitmagnet_effects_core.submit_requires_capability`); `submit` refuses non-cleanup effects while `Draining` and refuses all effects while `Stopped` (`proof bitmagnet_effects_core.submit_enforces_phase_fence`); `submit` enforces `in_flight <= max_in_flight`, `permits_held <= max_permits`, `dispatched <= max_total_dispatched`, and `permits >= 1` (`proof bitmagnet_effects_core.submit_enforces_budget_bounds`); `settle` never panics/overflows and preserves conservation, budget bounds, and permit sum agreement (`proof bitmagnet_effects_core.settle_preserves_conservation_and_bounds`); `settle(TransientFailed)` retries iff `Running`, `retryable`, `attempts < max_retries`, capability still granted, and dispatch/permit budget allows (`proof bitmagnet_effects_core.retry_revalidates_authority`); `settle(Uncertain)` never increments `succeeded` and charges both `uncertain` and `abandoned` (`proof bitmagnet_effects_core.settle_uncertain_never_succeeds`); `begin_drain` latches the first stop reason from `Running` and ignores later drain calls (`proof bitmagnet_effects_core.begin_drain_first_reason_wins`); `abort_in_flight` releases all active effects and permits and charges them to `uncertain` and `abandoned` (`proof bitmagnet_effects_core.abort_in_flight_marks_all_uncertain`); `finish` returns `Clean` iff stopped via `ExternalStop` with zero active, permits, abandoned, uncertain, and failed effects (`proof bitmagnet_effects_core.clean_exit_sound`); Positive witness that a valid submission settles cleanly to `ExitVerdict::Clean` (non-vacuity) (`proof bitmagnet_effects_core.some_effect_completes_cleanly`); `EffectKernel::new` establishes the `Refines` simulation relation with `EffectsCore.Spec.init` (`refinement bitmagnet_effects_core.effects_init_refines_spec`); Every translated `EffectKernel` operation simulates `EffectsCore.Spec.step` with identical observable decision and preserves `Refines` (`refinement bitmagnet_effects_core.effects_step_refines_spec`); Every finite operation history on translated `EffectKernel` succeeds without panic/overflow, preserves `Refines`, and produces the exact observable trace of `EffectsCore.Spec.run` (`refinement bitmagnet_effects_core.effects_every_history_refines_spec`); Bounded symbolic Kani proof that `CapMask::attenuate` is monotonic and never authorizes ungranted capabilities (`harness bitmagnet_effects_core::kani_proofs::cap_mask_attenuation_is_monotonic_and_never_escalates`); Bounded symbolic Kani proof of capability gating, positive permits, budget bounds, and conservation on `submit` (`harness bitmagnet_effects_core::kani_proofs::submit_enforces_capability_and_budget_bounds`); Bounded symbolic Kani proof of first-reason drain latching, cleanup-only draining fence, and stopped refusal (`harness bitmagnet_effects_core::kani_proofs::draining_blocks_non_cleanup_and_stopped_blocks_all`); Bounded symbolic Kani proof that `settle` releases held permits, preserves conservation, and accounts `Uncertain` separately from `Succeeded` (`harness bitmagnet_effects_core::kani_proofs::settle_preserves_conservation_and_releases_permits`); Bounded symbolic Kani proof that transient retry revalidates phase, retryable flag, retry ceiling, revoked capability, and dispatch budget (`harness bitmagnet_effects_core::kani_proofs::retry_revalidates_phase_capability_and_budget`); Bounded symbolic Kani proof that `abort_in_flight` marks uncertain/abandoned and `finish` returns `Clean` iff external stop with zero active/permits/abandoned/uncertain/failed (`harness bitmagnet_effects_core::kani_proofs::finish_clean_verdict_is_sound_and_abort_marks_uncertain`)
- **Not proven:** `bitmagnet-rs/crates/bitmagnet-effects/src/runtime.rs`: Runtime choke point wrapping `EffectKernel` with handlers, bracket cleanup, scoped attenuation, and trace recording; covered at L3 by `driver effects_runtime::*`, `generated effects_runtime_oracle*`, and `test conformance::*`, and at L4 by `rule effects-chokepoint`
- **Assumed:** All side-effect execution routed through the effects system goes through `EffectRuntime` without bypassing `EffectKernel` (`bitmagnet-rs/crates/bitmagnet-effects/src/runtime.rs::EffectRuntime`, watched by `rule effects-chokepoint`, `driver effects_runtime::real_effects_runtime`); Total submissions, dispatches, retries, and active permit sums remain within `u64` headroom enforced by admission checks (`bitmagnet-rs/crates/bitmagnet-effects-core/src/lib.rs::EffectKernel`, watched by `planted/effects-core.toml: fits_add ignores permit weight delta and allows permit budget overflow`, `proof bitmagnet_effects_core.submit_enforces_budget_bounds`)
- **Refused:** L2: 17 in the same campaigns; L3: 8 in the same campaigns; 8 bugs planted in the code by [`planted/effects-core.toml`](spec/planted/effects-core.toml), when somebody starts them; 6 bugs planted in the code by [`kani_controls.py`](spec/kani_controls.py), in CI
- **About the controls:** Six Spock negative-control models, six unbounded Z3 inductive flaw controls, five Everystate negative-control charts, three buggy Spock drivers, five Ephyra negative-control mutations, eight planted Rust bugs in `planted/effects-core.toml` breaking both L5 `Promises.lean` and L6 `Refinement.lean` plus unit/Ephyra tests, and six Kani planted-bug controls in `kani_controls.py`.
- **Bounds:** Lean L5/L6 proofs hold for all arbitrary capability masks, budgets, and finite operation histories subject to `u64` counter headroom (`HasRoom`), and Spock's `effects_unbounded` inductive proof covers unbounded budgets and capability sets for 2 slots. Finite Spock/Everystate models check 2 slots, 3 capabilities, and budgets up to 4 dispatches; Kani checks bounded 1-slot symbolic transitions; Ephyra checks 1,200 randomized histories up to length 24; Spock drivers check 40 runs of 30 steps exercising all 12 actions.
- **Missing:** Remaining side-effecting subsystems outside `batch_effects` have not yet migrated onto `EffectRuntime`; async handler cancellation and host I/O latency live outside the pure kernel model.
- **Architecture:** Additional subsystems migrate onto `EffectRuntime` through typed handlers and scoped capabilities.
- **Way to L6:** Spock safety/liveness + Z3 unbounded inductive proofs, Everystate TLA+ statecharts, Spock model-driven execution, Ephyra randomized history checking with shrinking, Semguard choke-point enforcement, Kani bounded symbolic verification, and Aeneas + pinned `slean` L5/L6 trace refinement.
- **Done when:** Zero `sorry`, zero non-standard axioms, zero bypasses of `effects-chokepoint`, and every planted bug refused for its predicted reason across Lean L5/L6, Kani, Ephyra, Spock, and Everystate.

## One abstraction for each class of defects

| Abstraction | Rules out | Now | Next |
| --- | --- | --- | --- |
| **A transaction with a limit and three answers**<br>`bitmagnet-db/src/bounded.rs` | A lost reply taken for success or for a rollback, a read that writes, a statement that hangs, a limit that somebody forgot | In use for reads, in which PostgreSQL refuses to write, for the cleanup of the queue, for both writers of the crawler, and as `Write` for the worker's save and deletion of torrents and for our own importer. Two answers only for `sqlx`, which is why the others have to move. | The claim. GraphQL's go with [#44](https://github.com/dashed/bitmagnet/issues/44). |
| **A batch that is saved in parts**<br>`bitmagnet-db/src/save_in_parts.rs` | One bad item that costs the others, a batch given up because the database was busy, one that may be saved and is counted as refused, an item that ends twice or never | Both crawler writers use this operation. The command line and `POST /import` share the importer that uses it. `bitmagnet-save-tries` decides what follows each attempt. Its successful answer covers the part. The crawler accounts separately for blocked torrents and sources without a torrent. CI checks theorems about its translation into Lean in [`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md). `save_error.rs` interprets database errors. | Model a valid line held past the save deadline in the importer. |
| **One order for all locks**<br>`bitmagnet-db/src/write.rs` | Two transactions that wait for each other, also through a third one or through a second connection of the same program | Every Rust writer — the worker, crawler, queue claim/cleanup/producer, importer, and JSON API — goes through `Write` (and `RestingWrite` across resting claims). Only `bitmagnet-db` may touch `BoundedTransaction`, enforced by Semguard (`lock-order`) and `only_in`. A step for a lock that comes too early does not compile. | Verify every SQL statement's actual PostgreSQL lock set (including foreign keys, triggers and unique indexes) against its declared step, and check `Write::beside` callers statically. |
| **A job for a change**<br>`bitmagnet-queue/src/producer_pg.rs` | A change that no job reads, a batch that fails because an equal job waits, two programs that disagree on what a duplicate is | One function in the database, so that Go and Rust share it, and rights can enforce it. | Every writer moves to it, and roles lose the right to insert jobs in any other way. |
| **One loop for all queues**<br>`bitmagnet-queue/src/worker.rs` | A claim after a stop, a retry without a pause, a worker that ends on its first error | The batch worker and the `process_torrent` worker use it. The cleanup is a step of it. | Every new queue worker starts on it. |
| **One stage of the crawler**<br>`bitmagnet-dht-crawler/src/stage.rs` | A hash lost without a trace, a stage that misses the stop, a limit that one stage counts differently | All six stages say only what they do with a hash or a batch, where a result goes, and why a hash leaves. The two that save also share what the writer's answer means, in `batch_write.rs`. | The books say what the loop does next, so that a proof can be about it. |
| **A write for the version that was read**<br>`bitmagnet-blocking/src/versions.rs` | An old result over a new one, a deletion of what came back | The classifier's deletions and the save of classifications use it. | A deletion says who decided it, so that the classifier's cannot go without a version. |
| **Proof that a file is on disk**<br>`bitmagnet-common/src/on_disk.rs` | A watermark or a manifest that names what a power cut can take back | The Parquet tool uses it for all files, and the search index for its watermark. The writer of the search index has an `OnDisk` of its own, for what Tantivy has written. | None. |
| **The wait after a failure**<br>`bitmagnet-common/src/backoff.rs` | A loop without a pause, an overflow after many failures | One function for every wait that doubles: the followers of the search index and of Parquet, the check of the TMDB key, a request to TMDB, which adds Go's random part, a receive that fails in the DHT, and a batch that the crawler can't save. A job waits by Go's other formula, in a file of its own. Two pauses never grow and don't use it: a listener that fails (1 s), and a poll that fails (the worker's interval). Clippy refuses each sleep and each timer in a library or a program, unless the line above it says why it is there (`bitmagnet-rs/clippy.toml`). It doesn't check that the reason is true, tests may wait as they like, and `publish.rs` of `bitmagnet-parquet` may make every call that its crate forbids. | Nothing: what it says is proven for every interval and every number of failures, see [follower-wait](#follower-wait). |
| **The frame of a program**<br>`bitmagnet-program/src/frame.rs` | A signal that is missed, a metrics server that keeps a program from ending, a stop without a limit | The DHT crawler, the DHT observer, the JSON API, Torznab, the batch worker and the three search services run in it. GraphQL, the export to Parquet and the `process_torrent` worker wait for a signal by themselves, without a limit for their stop. Found in:<br>`bitmagnet-common/src/serve.rs`<br>`bitmagnet-graphql/src/main.rs`<br>`bitmagnet-parquet/src/bin/bitmagnet-parquet.rs`<br>`bitmagnet-processor/src/bin/bitmagnet-process-torrent-worker.rs` | The `process_torrent` worker. Then one program out of all, see [#41](https://github.com/dashed/bitmagnet/issues/41), whose parts are the work of one frame. |
| **The HTTP server of a program**<br>`bitmagnet-program/src/http.rs` | A client that keeps a connection by sending nothing, or keeps a program from ending. A server that spins if the process has no file descriptor left | The frame makes it, so its four programs have it. GraphQL calls `axum::serve`, which sets no limit for a request's head. Found in:<br>`bitmagnet-graphql/src/main.rs` | None. GraphQL keeps its gap, because it goes away with [#44](https://github.com/dashed/bitmagnet/issues/44). |
| **A capability-gated effects runtime**<br>`bitmagnet-effects/src/runtime.rs` | An unauthorized effect, capability escalation, permit or dispatch budget overflow, retry after drain or revocation, uncertain work counted as succeeded, or clean exit with abandoned effects | The pure `EffectKernel` in `bitmagnet-effects-core` is translated with Aeneas and proven at L5 (`Promises.lean` + Kani) and L6 (`Refinement.lean`) against an independent abstract specification. `EffectRuntime` wraps it with bracket cleanup, scoped attenuation, and Semguard's `effects-chokepoint` rule; `bitmagnet-queue::batch_effects` is its first production consumer. | Adopt `EffectRuntime` across additional queue and crawler side-effect boundaries. |
| **A decision without I/O**<br>`bitmagnet-batch-plan/src/lib.rs` | A rule that only a test with a database can check | The batch planner, the routing tree, the decoder, the filter and the books of the crawler's stages are like this already. The books are a crate without the standard library, so they can't do I/O. | The same for what the worker does with each torrent, and for the follower's next window. Only such code can be proven. |
| **One of each at a time**<br>`bitmagnet-dht/src/one_each.rs` | A slow or in-flight IP address re-queued into the same maintenance lane, a leaked permit on drop/cancel/panic/stop, a gone retained node queried after removal, or a maintenance worker validating one IP and dispatching to a concurrently moved IP | All three DHT crawler maintenance lanes (`ping`, `find_node`, `sample_infohashes`) go through `NodeLanes` (`node_lanes.rs`) built on `OneEach`. Producers exclude occupied addresses in `KTable` (`get_oldest_nodes`, `get_nodes_for_sample_infohashes`), workers hold `HeldNode` until the query finishes and obtain both permit validation and the dispatched `SocketAddr` from one atomic `HeldNode::dispatch_addr` / `KTableNodeHandle::live_addr` snapshot, and `bitmagnet_dht_crawler_nodes_already_asked_total` counts duplicate offers by source. | None. |

## Crawler decisions to review

CI looks for branches in modules of `bitmagnet-dht-crawler-app`. It uses names to estimate which modules the program uses. It fails if one has neither a row above that names this program nor a line here. `python3 -B docs/dev/rust-rewrite/spec/assurance.py decisions` lists them all, with their functions. A module with a row can still have a decision that the row is not about. Then it is here as well, if somebody has noticed it: CI can't tell.

Still open:

- `bitmagnet-common/src/accept.rs`: After which errors a server of the program goes on taking connections, and after how long: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-common/src/backoff.rs`: How long the receive loop of the DHT waits after an error. `follower-wait` has proofs about the same function, for other programs: [#222](https://github.com/dashed/bitmagnet/issues/222).
- `bitmagnet-common/src/metrics.rs`: Whether the metrics have an address of their own, and what a request there gets: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-common/src/serve.rs`: Which addresses the program can have, before it starts anything: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-common/src/signals.rs`: Which signals ask for a stop, and what a second one does: [#233](https://github.com/dashed/bitmagnet/issues/233).
- `bitmagnet-db/src/config.rs`: Which settings of the database count if there are several: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-db/src/goose.rs`: Whether the database has the migration that the program needs: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-db/src/pauses.rs`: How long the crawler waits before asking the database again: [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-db/src/save_error.rs`: Whether an error means that a batch is refused, that the database is busy, or that nobody knows: [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-db/src/save_in_parts.rs`: In which parts a batch is tried again, how long the pauses are, and when nothing can be saved at all: [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-dht/src/announce_token.rs`: Which token a peer gets, and for which address it is good: [#221](https://github.com/dashed/bitmagnet/issues/221).
- `bitmagnet-dht/src/dht_bootstrap_ping_producer.rs`: Which bootstrap nodes are asked, at which of their addresses, and when again: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_crawler_target.rs`: When the crawler looks for another random ID: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_discovered_node_find_worker.rs`: What an answer to `find_node` changes, and how the worker ends: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_discovered_node_ping_worker.rs`: What an answer to a ping changes, and how the worker ends: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_discovered_node_scheduler.rs`: To which of the workers a discovered node goes, and what is dropped if there is no room: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_discovery.rs`: What happens with a discovered node if nobody has room for it: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_info_hash_deduper.rs`: Which sampled hashes count as known already. That the cells of the filter are right is `filter-cells`: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_oldest_node_find_producer.rs`: Which old nodes are asked for other nodes, and when: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_oldest_node_ping_producer.rs`: Which old nodes are asked whether they are still there, and when: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/dht_runtime.rs`: How a question to a node ends, and what is still waited for at the end: [#220](https://github.com/dashed/bitmagnet/issues/220).
- `bitmagnet-dht/src/dht_runtime_health.rs`: When the DHT counts as working: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-dht/src/dht_sample_infohashes_producer.rs`: Which nodes are asked for a sample of hashes, and when: [#224](https://github.com/dashed/bitmagnet/issues/224).
- `bitmagnet-dht/src/krpc.rs`: Which fields a message has on the wire: [#221](https://github.com/dashed/bitmagnet/issues/221).
- `bitmagnet-dht/src/ktable.rs`: Which command changes which of the tables, and which nodes a question to them gets: [#219](https://github.com/dashed/bitmagnet/issues/219).
- `bitmagnet-dht/src/node_table.rs`: Which nodes are the closest ones, and under which address a node counts: [#219](https://github.com/dashed/bitmagnet/issues/219).
- `bitmagnet-dht/src/not_asked.rs`: Which counters show questions that wait and questions that were refused: [#216](https://github.com/dashed/bitmagnet/issues/216).
- `bitmagnet-dht/src/receive.rs`: Which packets are taken, and which errors of the socket are waited out: [#222](https://github.com/dashed/bitmagnet/issues/222).
- `bitmagnet-dht/src/scrape.rs`: Which length a filter of a scrape has to have: [#218](https://github.com/dashed/bitmagnet/issues/218).
- `bitmagnet-dht/src/tokio_ipv4_udp.rs`: Which errors of the socket are about one peer alone: [#222](https://github.com/dashed/bitmagnet/issues/222).
- `bitmagnet-dht-crawler/src/app_config.rs`: Which settings the crawler takes, and what they come to: [#225](https://github.com/dashed/bitmagnet/issues/225).
- `bitmagnet-dht-crawler/src/batch_write.rs`: How each batch result affects item counts and the hashes passed to the next stage. See [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-dht-crawler/src/blocked_torrents.rs`: Which hashes are taken out because they are blocked: [#226](https://github.com/dashed/bitmagnet/issues/226).
- `bitmagnet-dht-crawler/src/closer_nodes.rs`: Which closer nodes a get-peers lookup asks, in order and without duplicates. Covered by `dht_closer_nodes.spock` and its driver: [#227](https://github.com/dashed/bitmagnet/issues/227).
- `bitmagnet-dht-crawler/src/downstream_composition.rs`: Which sizes of queues and stages are refused: [#225](https://github.com/dashed/bitmagnet/issues/225).
- `bitmagnet-dht-crawler/src/get_peers.rs`: How the get-peers stage hands the chosen peers to the next stage and accounts for a stop. See [#227](https://github.com/dashed/bitmagnet/issues/227).
- `bitmagnet-dht-crawler/src/lookup_end.rs`: Which result of a stage ends a lookup, and what the next lookup learns from it: [#216](https://github.com/dashed/bitmagnet/issues/216).
- `bitmagnet-dht-crawler/src/mse.rs`: How an MSE/PE encrypted handshake exchanges keys, synchronizes on VC, selects plaintext or RC4, and streams encrypted bytes: [#228](https://github.com/dashed/bitmagnet/issues/228).
- `bitmagnet-dht-crawler/src/node_query.rs`: How the caller applies the table update and offers the returned nodes when a queue fills or closes. See [#227](https://github.com/dashed/bitmagnet/issues/227).
- `bitmagnet-dht-crawler/src/observe_info_hash.rs`: How the mode that saves nothing takes its hashes, and when it ends: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-dht-crawler/src/observe_only_supervisor.rs`: In which order the mode that saves nothing starts and ends, and whether that end is a good one: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-dht-crawler/src/peer_wire_meta_info_requester.rs`: Which messages of a peer are taken, and when it is given up: [#228](https://github.com/dashed/bitmagnet/issues/228).
- `bitmagnet-dht-crawler/src/persist_source.rs`: Which scrape for a hash supplies both counts and how the two filters become counts. See [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/persist_torrent.rs`: Which rows a torrent gets, which of its files are left out, and which job: [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/persist_torrent_worker.rs`: How the worker supplies positions for a v2 reply, keeps earlier pages after a failed lookup and hands on scrapes. See [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/pg_save.rs`: What becomes of a batch after each answer of the database: [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-dht-crawler/src/pg_source_batch_writer.rs`: Which duplicate hashes or out-of-range counts cause rejection before a source write. See [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/pg_torrent_batch_writer.rs`: Which torrent identities and file rows are refused before the writer starts a transaction. See [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/pg_torrent_triage_lookup.rs`: What the database already has of a hash: [#226](https://github.com/dashed/bitmagnet/issues/226).
- `bitmagnet-dht-crawler/src/pg_torrent_v2_lookup.rs`: Which v2 rows reach the worker and when a decoding error invalidates the reply. See [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-dht-crawler/src/questions.rs`: Which failures of a read the crawler retries, and which errors end the wait: [#216](https://github.com/dashed/bitmagnet/issues/216).
- `bitmagnet-dht-crawler/src/rate_limited_meta_info_requester.rs`: Whether it is a peer's turn: [#223](https://github.com/dashed/bitmagnet/issues/223).
- `bitmagnet-dht-crawler/src/refusals.rs`: Which counters record a refusal of metadata, and which reasons count together: [#216](https://github.com/dashed/bitmagnet/issues/216).
- `bitmagnet-dht-crawler/src/scrape.rs`: How the scrape stage delivers counts to the source writer and accounts for a stop. See [#227](https://github.com/dashed/bitmagnet/issues/227).
- `bitmagnet-dht-crawler/src/search.rs`: Whether nodes and peers are still asked after a stop: [#227](https://github.com/dashed/bitmagnet/issues/227).
- `bitmagnet-dht-crawler/src/stage/books.rs`: Which call of the ledger belongs to what a stage does, and what is counted if a batch is dropped: [#38](https://github.com/dashed/bitmagnet/issues/38).
- `bitmagnet-dht-crawler-app/src/app_config.rs`: Which deadlines for the stop are refused: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-dht-crawler-app/src/http.rs`: When the crawler says that it is ready: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-dht-crawler-app/src/process.rs`: How the crawler turns a shutdown snapshot into its exit result, see `program-end`: [#233](https://github.com/dashed/bitmagnet/issues/233).
- `bitmagnet-metainfo/src/cost.rs`: How much of the memory limit an info takes, see `peer-memory`: [#38](https://github.com/dashed/bitmagnet/issues/38).
- `bitmagnet-metainfo/src/info.rs`: How the parser selects names, files and lengths before the metadata rules use those values. The proof assumes decoded inputs. See [#216](https://github.com/dashed/bitmagnet/issues/216).
- `bitmagnet-model/src/enums.rs`: Which kind of file a name stands for: [#230](https://github.com/dashed/bitmagnet/issues/230).
- `bitmagnet-program/src/http.rs`: How long the last requests are still served: [#232](https://github.com/dashed/bitmagnet/issues/232).
- `bitmagnet-program/src/lib.rs`: Which work the program will start under the given time limits, see `program-end`: [#233](https://github.com/dashed/bitmagnet/issues/233).
- `bitmagnet-program/src/task.rs`: Whether a task of the frame ends before the deadline: [#233](https://github.com/dashed/bitmagnet/issues/233).
- `bitmagnet-save-tries/src/lib.rs`: What follows after each try to save a part: the same again, half of it, or the end: [#231](https://github.com/dashed/bitmagnet/issues/231).
- `bitmagnet-save-tries/src/maybe_saved.rs`: What a part counts as if an earlier try may have saved it: [#231](https://github.com/dashed/bitmagnet/issues/231).

Modules outside the crawler’s decisions:

- `bitmagnet-batch-plan/src/lib.rs`: Of the queue workers, see `batch-plan`. The crawler adds jobs and runs none.
- `bitmagnet-common/src/go.rs`: Reads settings of other programs. The crawler has a reader of its own in `app_config.rs`.
- `bitmagnet-common/src/lib.rs`: Sets up what is printed. Nothing is done because of it.
- `bitmagnet-common/src/on_disk.rs`: For files on the disk. The crawler writes none.
- `bitmagnet-common/src/seldom.rs`: How often a warning is printed. Nothing is done because of it.
- `bitmagnet-common/src/settings.rs`: Other programs read arguments and variables here. The crawler calls `DhtCrawlerWriterAppConfig::parse`.
- `bitmagnet-db/src/bounded/resting.rs`: The queue worker sets aside a claim transaction. The crawler claims no jobs.
- `bitmagnet-db/src/racer.rs`: Reads with two statements, see `second-statement`. The crawler has no such read.
- `bitmagnet-db/src/reader.rs`: The crawler uses ordinary reads here. Only the reader that can try a second statement uses `Snapshot::attempt`.
- `bitmagnet-effects-core/src/lib.rs`: Of the effects runtime, see `effects-runtime`. The crawler adds jobs and runs no batch effect worker.
- `bitmagnet-effects/src/handler.rs`: Handler trait and outcome types for `effects-runtime`. The crawler runs no batch effect worker.
- `bitmagnet-effects/src/program.rs`: Composable effect programs and brackets for `effects-runtime`. The crawler runs no batch effect worker.
- `bitmagnet-effects/src/runtime.rs`: Of the effects runtime, see `effects-runtime`. The crawler adds jobs and runs no batch effect worker.
- `bitmagnet-effects/src/trace.rs`: Spock/Everystate trace recording for `effects-runtime`. The crawler runs no batch effect worker.
- `bitmagnet-fts/src/lib.rs`: The text search of other programs. The crawler writes no search text.
- `bitmagnet-fts/src/tokenizer.rs`: The text search of other programs. The crawler writes no search text.
- `bitmagnet-job-plan/src/lib.rs`: A worker decides the outcome of a claimed job. The crawler only adds jobs.
- `bitmagnet-metainfo/src/short_text.rs`: Where a text in an error is cut. Nothing is done because of it.
- `bitmagnet-model/src/blob.rs`: What can go one way or the other here is the reading of a list of files. The crawler only writes them.
- `bitmagnet-model/src/info_hash.rs`: Reads a hash from text. The crawler gets its hashes as bytes.
- `bitmagnet-model/src/torrent.rs`: Reads a torrent from the database. The crawler only writes them.
- `bitmagnet-program/src/grpc.rs`: For programs that answer gRPC. The crawler has no such server.
- `bitmagnet-program/src/measures.rs`: Puts the numbers of the work beside those of the process. Nothing is done because of them.
- `bitmagnet-queue/src/admission.rs`: Workers decide whether to claim a job. The crawler claims none.
- `bitmagnet-queue/src/backoff.rs`: Of the queue workers, see `backoff`. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/batch.rs`: A worker collects pages for a batch job. The crawler adds only `process_torrent` jobs.
- `bitmagnet-queue/src/batch_handler.rs`: A worker plans a batch job. The crawler adds only `process_torrent` jobs.
- `bitmagnet-queue/src/batch_effects.rs`: A worker executes batch job effects through `effects-runtime`. The crawler adds only `process_torrent` jobs.
- `bitmagnet-queue/src/batch_pg.rs`: A worker reads a page for a batch job. The crawler adds only `process_torrent` jobs.
- `bitmagnet-queue/src/claim.rs`: Of the queue workers, see `queue-one-owner`. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/cleanup/sweep.rs`: Of the queue workers, see `cleanup-sweep`. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/cleanup.rs`: Of the queue workers, see `queue-cleanup`. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/error_text.rs`: What is saved of an error of a job. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/job.rs`: How a status is written as text. The crawler's jobs all have the same one.
- `bitmagnet-queue/src/message.rs`: What can go one way or the other here are the jobs for batches and for lists of files. The crawler adds neither.
- `bitmagnet-queue/src/pause.rs`: A lost claim postpones a job. The crawler runs no jobs.
- `bitmagnet-queue/src/pg.rs`: Reads the status of a job. The crawler adds jobs and reads none.
- `bitmagnet-queue/src/settlement.rs`: Of the queue workers, see `job-settlement`. The crawler adds jobs and runs none.
- `bitmagnet-queue/src/started.rs`: A worker records which claimed jobs it has started. The crawler claims none.
- `bitmagnet-queue/src/worker.rs`: Of the queue workers, see `worker-loop`. The crawler adds jobs and runs none.
- `bitmagnet-unchanged/src/lib.rs`: The classifier checks the versions of rows that it read. The crawler never writes a classification.

## Modules that no program uses

CI fails if there is another one, or if one of these is wired up or gone.

- `bitmagnet-effects/src/sim.rs`: Deterministic in-memory effect handler for unit tests, Spock drivers, and Ephyra campaigns.
- `bitmagnet-graphql/src/normalize.rs`: For one test. Goes with GraphQL, see [#44](https://github.com/dashed/bitmagnet/issues/44).
