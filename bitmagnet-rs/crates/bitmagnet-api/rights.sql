-- What the role needs that runs bitmagnet-api. It only reads.
--
-- tests/go_parity runs the server with these rights and no others.

GRANT SELECT ON
  content,
  content_attributes,
  content_collections,
  content_collections_content,
  goose_db_version,
  metadata_sources,
  queue_jobs,
  torrent_contents,
  torrent_file_summary,
  torrent_source_daily_counts,
  torrent_source_daily_counts_state,
  torrent_sources,
  torrent_tags,
  torrents,
  torrents_torrent_sources
TO bitmagnet_api;

-- Older torrents have their files here. As long as this table exists, the server reads them.
GRANT SELECT ON torrent_files TO bitmagnet_api;
