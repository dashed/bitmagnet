// What the app asks a server and what it changes there, in the app's own words. No page knows how a
// server is asked: that is up to the translators in `graphql.ts` and `json.ts`.
//
// A value that isn't known is always `null`, never left out, whichever server answers.

import type { components } from "./generated/openapi";

type Schemas = components["schemas"];

export type ContentType = Schemas["ContentType"];
export type FileType = Schemas["FileType"];
export type Language = Schemas["Language"];
export type SearchBackend = Schemas["Backend"];
export type SearchFallback = Schemas["Fallback"];
export type SearchMissingPart = Schemas["MissingPart"];
export type VideoResolution = Schemas["VideoResolution"];
export type VideoSource = Schemas["VideoSource"];

export type FilesStatus = "multi" | "no_info" | "over_threshold" | "single";
export type HealthStatus = "down" | "inactive" | "unknown" | "up";
export type JobStatus = "failed" | "pending" | "processed" | "retry";
export type MetricsBucketDuration = "day" | "hour" | "minute";

/** A number, and whether counting exactly would have taken too long. */
export type Count = { count: number; isEstimate: boolean };

export type Order<Field extends string> = { descending: boolean; field: Field };

/** Bytes. Both ends belong to the range. */
export type SizeRange = { max?: number; min?: number };

// Torrents

/** What the matching torrents can be filtered and counted by. */
export type TorrentFacet =
  | "content_type"
  | "file_type"
  | "genre"
  | "language"
  | "torrent_source"
  | "torrent_tag"
  | "video_resolution"
  | "video_source";

/** `null` is "unknown". */
export type TorrentFilters = {
  content_type?: (ContentType | null)[];
  file_type?: FileType[];
  genre?: string[];
  language?: Language[];
  publishedAt?: string;
  size?: SizeRange;
  torrent_source?: string[];
  torrent_tag?: string[];
  video_resolution?: (VideoResolution | null)[];
  video_source?: (VideoSource | null)[];
};

export type TorrentOrderField =
  | "files_count"
  | "leechers"
  | "name"
  | "published_at"
  | "relevance"
  | "seeders"
  | "size"
  | "updated_at";

export type TorrentSearch = {
  /** By what to count the torrents that match. */
  facets: readonly TorrentFacet[];
  filters: TorrentFilters;
  limit: number;
  /** The server must not answer from what it remembers of an earlier search. */
  noCache: boolean;
  order: Order<TorrentOrderField>;
  /** The first page is 1. */
  page: number;
  query: string;
};

export type FacetCount = Count & {
  label: string;
  /** What to put into the filter. */
  value: string | null;
};

/** A torrent as the person sees it. One that was deleted and came back has another time. */
export type SeenTorrent = {
  /** Exactly as the server wrote it, to the microsecond. A `Date` would lose a part of it. */
  createdAt: string | null;
  infoHash: string;
};

export type TorrentItem = {
  contentType: ContentType | null;
  dhtFirstSeenAt: string | null;
  dhtLastSeenAt: string | null;
  dhtSeenCount: number;
  /** A torrent can be there several times, with another `id` for each content. */
  id: string;
  infoHash: string;
  leechers: number | null;
  publishedAt: string | null;
  seeders: number | null;
  title: string;
  torrent: {
    createdAt: SeenTorrent["createdAt"];
    fileExtensions: string[];
    filesCount: number | null;
    magnetUri: string;
    name: string;
    singleFile: boolean;
    size: number;
  };
};

export type TorrentPage = {
  /** Which search backend answered this page, or `null` when the server does not report it. */
  backend: SearchBackend | null;
  /** Only the facets that were asked for, and that could be counted. */
  facets: Partial<Record<TorrentFacet, FacetCount[]>>;
  /** Why PostgreSQL answered instead of the path index, or `null` when there was no fallback. */
  fallback: SearchFallback | null;
  hasNextPage: boolean;
  /** Parts of the answer that could not be completed in time or memory. */
  incomplete: SearchMissingPart[];
  items: TorrentItem[];
  total: Count;
};

export type NamedLanguage = { id: string; name: string };

export type Content = {
  attributes: { key: string; source: string; value: string }[];
  collections: { name: string; type: string }[];
  externalLinks: { key: string; name: string; url: string }[];
  originalLanguage: NamedLanguage | null;
  originalTitle: string | null;
  overview: string | null;
  releaseDate: string | null;
  releaseYear: number | null;
  title: string;
  voteAverage: number | null;
  voteCount: number | null;
};

export type TorrentDetail = {
  /** What the classifier took the torrent for. `null`: it hasn't looked at the torrent yet. */
  classified: {
    content: Content | null;
    contentType: ContentType | null;
    episodes: string | null;
    languages: NamedLanguage[];
    title: string;
  } | null;
  createdAt: SeenTorrent["createdAt"];
  dhtFirstSeenAt: string | null;
  dhtLastSeenAt: string | null;
  dhtSeenCount: number;
  filesCount: number | null;
  filesStatus: FilesStatus;
  /** Only for a torrent that is a file. */
  fileType: FileType | null;
  infoHash: string;
  leechers: number | null;
  magnetUri: string;
  name: string;
  publishedAt: string | null;
  seeders: number | null;
  size: number;
  sources: {
    firstSeenAt: string | null;
    key: string;
    lastSeenAt: string | null;
    name: string;
    seenCount: number;
  }[];
};

export type TorrentFile = {
  fileType: FileType | null;
  /** The place in the torrent, from 0 on. */
  index: number;
  path: string;
  size: number;
};

/** `listed`: how many are kept. The torrent can have many more, and then `filesCount` says how many. */
export type TorrentFiles = { items: TorrentFile[]; listed: number };

export type TagSuggestion = { count: number; name: string };

// Files and paths

export type FileOrderField =
  | "last_seen"
  | "path"
  | "published_at"
  | "seeders"
  | "size"
  | "updated_at";

export type FileSearch = {
  limit: number;
  order: Order<FileOrderField>;
  page: number;
  query: string;
  size: SizeRange;
};

export type FileItem = {
  extension: string;
  index: number;
  infoHash: string;
  path: string;
  size: number;
  torrent: {
    dhtLastSeenAt: string | null;
    leechers: number | null;
    magnetUri: string;
    name: string;
    seeders: number | null;
    title: string;
    updatedAt: string | null;
  };
};

/** `moreMatch`: something else matches, or may, that no page shows. Go doesn't say, so it's `false` there. */
type FoundPage<Item> = { hasNextPage: boolean; items: Item[]; moreMatch: boolean };

export type FilePage = FoundPage<FileItem> & { total: Count };

/** Files under one path, or one file. */
export type PathGroup = { infoHashes: string[]; path: string };

export type PathPage = FoundPage<PathGroup>;

// The queue

export type JobOrderField = "created_at" | "priority" | "ran_at";

/** An empty list means all. */
export type JobFilters = { queues: string[]; statuses: JobStatus[] };

export type Job = {
  createdAt: string;
  error: string | null;
  id: string;
  maxRetries: number;
  /** JSON in a text. */
  payload: string;
  priority: number;
  queue: string;
  ranAt: string | null;
  retries: number;
  runAfter: string;
  status: JobStatus;
};

/** How many jobs there are of each kind. Each list leaves its own filter out. */
export type JobCounts = {
  queue: { count: number; value: string }[];
  status: { count: number; value: JobStatus }[];
};

export type JobPage = { counts: JobCounts; hasNextPage: boolean; items: Job[]; total: number };

/** Jobs that were made in the same bucket, and ran in the same one. */
export type QueueMetricsBucket = {
  count: number;
  createdAtBucket: string;
  queue: string;
  ranAtBucket: string | null;
  status: JobStatus;
  /** All of them together. `null`: they have not run yet, or did not wait. */
  waitedSeconds: number | null;
};

export type TorrentMetricsBucket = {
  bucket: string;
  count: number;
  source: string;
  updated: boolean;
};

export type Health = {
  checks: {
    /** `null`: never. */
    checkedAt: string | null;
    error: string | null;
    key: string;
    status: HealthStatus;
  }[];
  status: HealthStatus;
  workers: { key: string; started: boolean }[];
};

/** Where a new classification looks for the content of a torrent. "apis" includes "local". */
export type ContentLookup = "apis" | "local" | "none";

/** Everything that the app asks: `[what it asks with, what it gets]`. */
export type Questions = {
  /** How many jobs there are, of each status and together. */
  countJobs: [null, { status: JobCounts["status"]; total: number }];
  countTorrents: [null, Count];
  health: [null, Health];
  jobs: [
    { filters: JobFilters; limit: number; order: Order<JobOrderField>; page: number },
    JobPage,
  ];
  pathGroups: [{ limit: number; page: number; path: string }, PathPage];
  /** `lastSeconds`: `null` is from the beginning. */
  queueMetrics: [
    { bucketDuration: MetricsBucketDuration; lastSeconds: number | null; queue: string | null },
    QueueMetricsBucket[],
  ];
  searchFiles: [FileSearch, FilePage];
  searchTorrents: [TorrentSearch, TorrentPage];
  suggestPaths: [{ limit: number; prefix: string }, string[]];
  suggestTags: [{ exclude: string[]; prefix: string }, TagSuggestion[]];
  torrent: [{ infoHash: string }, TorrentDetail | null];
  torrentFiles: [{ infoHash: string; limit: number }, TorrentFiles];
  /** It has no "from the beginning": to read all torrents would take too long. */
  torrentMetrics: [
    { bucketDuration: MetricsBucketDuration; lastSeconds: number; source: string | null },
    { buckets: TorrentMetricsBucket[]; sources: { key: string; name: string }[] },
  ];
  version: [null, string];
};

/** Everything that the app changes. The answer only says that it is done. */
export type Changes = {
  changeTags: { change: "delete" | "put" | "set"; infoHashes: string[]; tags: string[] };
  deleteTorrents: { torrents: SeenTorrent[] };
  purgeJobs: JobFilters;
  reprocessMany: {
    lookup: ContentLookup;
    rematch: boolean;
    /** `null` in the list is "unknown". */
    torrents: "all" | "orphans" | (ContentType | null)[];
  };
  reprocessTorrents: { infoHashes: string[]; lookup: ContentLookup; rematch: boolean };
};

export type Question = keyof Questions;
export type Change = keyof Changes;
