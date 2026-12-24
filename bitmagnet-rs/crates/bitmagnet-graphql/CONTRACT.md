# bitmagnet-graphql: contract

## The database role for `torrent.reprocess`

The mutation has a PostgreSQL role of its own. When the API starts with the mutation enabled, it
checks the role (`admit_torrent_reprocess_writer_authority`), and refuses to start if the role has
one right too few or too many. So a deployment that changes the image may have to change the role at
the same moment.

The role is `LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`. It is no
member of another role and has no members. It has `USAGE` on the schema `public`, but no `CREATE`
there, and neither `CREATE` nor `TEMPORARY` on the database. Rights that `PUBLIC` has count as its own.

These are all its rights on tables:

| Table                         | Rights                         |
| ----------------------------- | ------------------------------ |
| `content`                     | SELECT                         |
| `content_attributes`          | SELECT                         |
| `content_collections`         | SELECT                         |
| `content_collections_content` | SELECT                         |
| `goose_db_version`            | SELECT                         |
| `queue_jobs`                  | INSERT                         |
| `torrent_contents`            | DELETE, INSERT, SELECT, UPDATE |
| `torrent_hints`               | SELECT                         |
| `torrent_tags`                | INSERT                         |
| `torrents`                    | SELECT                         |
| `torrents_torrent_sources`    | SELECT                         |

And these on single columns:

| Column                   | Rights         |
| ------------------------ | -------------- |
| `queue_jobs.fingerprint` | SELECT         |
| `queue_jobs.run_after`   | SELECT, UPDATE |
| `queue_jobs.status`      | SELECT         |
| `torrents.updated_at`    | UPDATE         |

It writes neither of the two columns that it may update. PostgreSQL asks for that right on some column
before a role may lock a row. The mutation locks a torrent while it writes its rows, and a waiting job
that is to read a change.

The function `ensure_process_torrent_jobs` (migration 38) needs no grant: everyone may execute it, and
it has the rights of its caller.

`testdata/parity/graphql-torrent-reprocess/writer-role.sql` creates such a role for the tests.
