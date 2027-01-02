// The JSON API of the Rust server. Its types are generated from the server's own description.

import { type Backend, type HttpRequest, type Operation, secondsAgo, unlessEmpty } from "./backend";
import { type Failure, OTHER_SERVER } from "./failure";
import type { components, paths } from "./generated/openapi";
import type {
  Changes,
  Content,
  FacetCount,
  FileItem,
  FileOrderField,
  Job,
  JobCounts,
  JobOrderField,
  Order,
  TorrentDetail,
  TorrentFacet,
  TorrentItem,
  TorrentOrderField,
  TorrentPage,
  TorrentSearch,
} from "./types";

type Schemas = components["schemas"];

type Json<T> = { content: { "application/json": T } };
type AnswerOf<T> = T extends { responses: { 200: Json<infer Answer> } } ? Answer : never;
type BodyOf<T> = T extends { requestBody: Json<infer Body> } ? Body : never;
type PathsWith<Method extends string> = {
  [Path in keyof paths]: paths[Path] extends Record<Method, { responses: object }> ? Path : never;
}[keyof paths];

function get<Path extends PathsWith<"get">, Answer>(
  path: Path,
  read: (answer: AnswerOf<paths[Path]["get"]>) => Answer,
): Operation<null, Answer> {
  const request: HttpRequest = { method: "GET", path };

  return { ask: () => request, read: (body) => read(body as never) };
}

function post<Path extends PathsWith<"post">, Request, Answer>(
  path: Path,
  body: (request: Request) => BodyOf<paths[Path]["post"]>,
  read: (answer: AnswerOf<paths[Path]["post"]>) => Answer,
  limits: Pick<Operation<Request, Answer>, "lastPage"> = {},
): Operation<Request, Answer> {
  return {
    ...limits,
    ask: (request) => ({ body: body(request), method: "POST", path }),
    read: (answer) => read(answer as never),
  };
}

/** Give the API time to report its own timeout before this browser gives up. */
const TIME_LIMIT_MS = 60_000;

/** With each code that a server can give. One that is missing here does not compile. */
const REASONS: Record<Schemas["ErrorCode"], Failure["reason"]> = {
  busy: "refused",
  foreign_page: "refused",
  // Something broke in the middle of it.
  internal: "unclear",
  invalid_request: "refused",
  method_not_allowed: "other_server",
  not_found: "other_server",
  not_json: "refused",
  // The server has lost the answer of its database, so it doesn't know either.
  outcome_unknown: "unclear",
  read_only: "refused",
  timed_out: "timed_out",
  too_large: "refused",
  torrents_not_found: "refused",
  torrents_replaced: "refused",
  unavailable: "refused",
};

const MAX_UINT32 = 0xffff_ffff;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonNegativeInt(value: unknown, max = Number.MAX_SAFE_INTEGER): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= max;
}

function assertAck(condition: boolean, message: string): asserts condition {
  if (!condition) {
    throw new Error(message);
  }
}

function failure(status: number, body: unknown): Failure | null {
  if (status >= 200 && status < 300) {
    if (!isRecord(body) || "error" in body) {
      return {
        message: "The server gave an answer that this page doesn't understand.",
        reason: "unclear",
        temporary: false,
      };
    }

    return null;
  }

  if (status < 400) {
    return {
      message: `The server answered with the status ${status}.`,
      reason: "unclear",
      temporary: false,
    };
  }

  const rawError = isRecord(body) ? body["error"] : undefined;
  const error =
    isRecord(rawError) && typeof rawError["code"] === "string"
      ? (rawError as Partial<Schemas["Error"]> & { code: string })
      : undefined;

  if (!error) {
    return status === 404 || status === 405
      ? OTHER_SERVER
      : {
          message: `The server answered with the status ${status}.`,
          reason: "unclear",
          temporary: status >= 500,
        };
  }

  // A newer server can have a code that this page doesn't know.
  const reason = (REASONS as Partial<Record<string, Failure["reason"]>>)[error.code] ?? "unclear";

  return reason === "other_server"
    ? OTHER_SERVER
    : {
        field: typeof error.field === "string" ? error.field : undefined,
        message:
          typeof error.message === "string"
            ? error.message
            : `The server answered with the status ${status}.`,
        reason,
        temporary: Boolean(error.temporary),
      };
}

// The torrent search

const FACETS = {
  content_type: "contentType",
  file_type: "torrentFileType",
  genre: "genre",
  language: "language",
  torrent_source: "torrentSource",
  torrent_tag: "torrentTag",
  video_resolution: "videoResolution",
  video_source: "videoSource",
} as const satisfies Record<TorrentFacet, Schemas["TorrentFacet"]>;

const ORDERS = {
  files_count: "filesCount",
  leechers: "leechers",
  name: "name",
  published_at: "publishedAt",
  relevance: "relevance",
  seeders: "seeders",
  size: "size",
  updated_at: "updatedAt",
} as const satisfies Record<TorrentOrderField, Schemas["OrderBy"]>;

/** The best match is always first, and the server takes no other wish. */
const torrentOrder = ({ descending, field }: Order<TorrentOrderField>): Schemas["Order"] =>
  field === "relevance" ? { by: "relevance" } : { by: ORDERS[field], descending };

function searchBody(search: TorrentSearch): Schemas["TorrentSearchRequest"] {
  const { filters } = search;

  return {
    facets: search.facets.map((facet) => FACETS[facet]),
    filters: {
      contentType: filters.content_type,
      genre: filters.genre,
      language: filters.language,
      publishedAt: filters.publishedAt,
      size: filters.size,
      torrentFileType: filters.file_type,
      torrentSource: filters.torrent_source,
      torrentTag: filters.torrent_tag,
      videoResolution: filters.video_resolution,
      videoSource: filters.video_source,
    },
    limit: search.limit,
    order: torrentOrder(search.order),
    page: search.page,
    query: search.query || undefined,
  };
}

function facetCounts(from: Schemas["FacetCounts"]): TorrentPage["facets"] {
  const counts = (facet: TorrentFacet): FacetCount[] | undefined =>
    from[FACETS[facet]]?.map(({ count, isEstimate, label, value }) => ({
      count,
      isEstimate,
      label,
      value: value ?? null,
    }));

  return {
    content_type: counts("content_type"),
    file_type: counts("file_type"),
    genre: counts("genre"),
    language: counts("language"),
    torrent_source: counts("torrent_source"),
    torrent_tag: counts("torrent_tag"),
    video_resolution: counts("video_resolution"),
    video_source: counts("video_source"),
  };
}

function torrentItem(item: Schemas["TorrentItem"]): TorrentItem {
  return {
    contentType: item.contentType ?? null,
    dhtFirstSeenAt: item.dhtFirstSeenAt ?? null,
    dhtLastSeenAt: item.dhtLastSeenAt ?? null,
    dhtSeenCount: item.dhtSeenCount,
    id: item.id,
    infoHash: item.infoHash,
    leechers: item.leechers ?? null,
    publishedAt: item.publishedAt ?? null,
    seeders: item.seeders ?? null,
    title: item.title,
    torrent: {
      createdAt: item.torrent.createdAt ?? null,
      fileExtensions: item.torrent.fileExtensions,
      filesCount: item.torrent.filesCount ?? null,
      magnetUri: item.torrent.magnetUri,
      name: item.torrent.name,
      singleFile: item.torrent.singleFile,
      size: item.torrent.size,
    },
  };
}

const BACKENDS = new Set<Schemas["Backend"]>(["path_index", "postgresql"]);

const torrentPage = (answer: Schemas["TorrentSearchAnswer"]): TorrentPage => {
  if (!BACKENDS.has(answer.backend) || !Array.isArray(answer.incomplete)) {
    throw new Error("Unexpected torrent search metadata.");
  }

  return {
    backend: answer.backend,
    facets: facetCounts(answer.facets),
    fallback: answer.fallback ?? null,
    hasNextPage: answer.hasNextPage,
    incomplete: [...answer.incomplete],
    items: answer.items.map(torrentItem),
    total: { count: answer.total.count, isEstimate: answer.total.isEstimate },
  };
};

// Files and paths

const FILE_ORDERS = {
  last_seen: "dhtLastSeenAt",
  path: "path",
  published_at: "publishedAt",
  seeders: "seeders",
  size: "size",
  updated_at: "updatedAt",
} as const satisfies Record<FileOrderField, Schemas["FileSearchOrderBy"]>;

const fileItem = ({ torrent, ...file }: Schemas["FoundFile"]): FileItem => ({
  extension: file.extension,
  index: file.index,
  infoHash: file.infoHash,
  path: file.path,
  size: file.size,
  torrent: {
    dhtLastSeenAt: torrent.dhtLastSeenAt ?? null,
    leechers: torrent.leechers ?? null,
    magnetUri: torrent.magnetUri,
    name: torrent.name,
    seeders: torrent.seeders ?? null,
    title: torrent.title,
    updatedAt: torrent.updatedAt ?? null,
  },
});

/** What there was no time for may match as well. */
const moreMatch = (answer: Pick<Schemas["PathSearchAnswer"], "incomplete" | "moreMatch">) =>
  answer.moreMatch || answer.incomplete.length > 0;

// One torrent

const content = (from: Schemas["Content"]): Content => ({
  attributes: from.attributes.map(({ key, source, value }) => ({ key, source, value })),
  collections: from.collections.map(({ name, type }) => ({ name, type })),
  externalLinks: from.externalLinks.map(({ key, name, url }) => ({ key, name, url })),
  originalLanguage: from.originalLanguage ?? null,
  originalTitle: from.originalTitle ?? null,
  overview: from.overview ?? null,
  releaseDate: from.releaseDate ?? null,
  releaseYear: from.releaseYear ?? null,
  title: from.title,
  voteAverage: from.voteAverage ?? null,
  voteCount: from.voteCount ?? null,
});

const torrentDetail = (torrent: Schemas["TorrentDetail"]): TorrentDetail => ({
  classified: torrent.classified
    ? {
        content: torrent.classified.content ? content(torrent.classified.content) : null,
        contentType: torrent.classified.contentType ?? null,
        episodes: torrent.classified.episodes ?? null,
        languages: torrent.classified.languages.map(({ id, name }) => ({ id, name })),
        title: torrent.classified.title,
      }
    : null,
  createdAt: torrent.createdAt ?? null,
  dhtFirstSeenAt: torrent.dhtFirstSeenAt ?? null,
  dhtLastSeenAt: torrent.dhtLastSeenAt ?? null,
  dhtSeenCount: torrent.dhtSeenCount,
  filesCount: torrent.filesCount ?? null,
  filesStatus: torrent.filesStatus,
  fileType: torrent.fileType ?? null,
  infoHash: torrent.infoHash,
  leechers: torrent.leechers ?? null,
  magnetUri: torrent.magnetUri,
  name: torrent.name,
  publishedAt: torrent.publishedAt ?? null,
  seeders: torrent.seeders ?? null,
  size: torrent.size,
  sources: torrent.sources.map(({ firstSeenAt, key, lastSeenAt, name, seenCount }) => ({
    firstSeenAt: firstSeenAt ?? null,
    key,
    lastSeenAt: lastSeenAt ?? null,
    name,
    seenCount,
  })),
});

// The queue

const JOB_ORDERS = {
  created_at: "createdAt",
  priority: "priority",
  ran_at: "ranAt",
} as const satisfies Record<JobOrderField, Schemas["JobOrderBy"]>;

const jobCounts = ({ queue, status }: Schemas["JobCounts"]): JobCounts => ({
  queue: queue.map(({ count, value }) => ({ count, value })),
  status: status.map(({ count, value }) => ({ count, value })),
});

const job = (from: Schemas["QueueJob"]): Job => ({
  createdAt: from.createdAt,
  error: from.error ?? null,
  id: from.id,
  maxRetries: from.maxRetries,
  payload: from.payload,
  priority: from.priority,
  queue: from.queue,
  ranAt: from.ranAt ?? null,
  retries: from.retries,
  runAfter: from.runAfter,
  status: from.status,
});

/** The server takes no longer list. The page itself leaves out the tags that the torrent has. */
const MOST_EXCLUDED_TAGS = 100;

// The changes

const tagChange = ({ change, tags }: Changes["changeTags"]): Schemas["TagChange"] =>
  change === "put" ? { add: tags } : change === "delete" ? { remove: tags } : { set: tags };

const whichTorrents = (torrents: Changes["reprocessMany"]["torrents"]): Schemas["Which"] =>
  typeof torrents === "string" ? torrents : { contentTypes: torrents };

/** Browsers have `crypto.randomUUID` only for a page that came over HTTPS. */
function newId(): string {
  const bytes = Array.from(crypto.getRandomValues(new Uint8Array(16)));
  const digits = bytes.map((byte) => byte.toString(16).padStart(2, "0")).join("");

  return digits.replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
}

/** Validates a single-step mutation acknowledgement carrying a non-negative integer count. */
function expectCountAck<Answer extends Record<Key, number>, Key extends keyof Answer & string>(
  key: Key,
  max = MAX_UINT32,
): (answer: Answer) => number {
  return (answer: unknown) => {
    assertAck(isRecord(answer) && isNonNegativeInt(answer[key], max), `Expected integer ${key}.`);

    return 0;
  };
}

/** Validates a single-step mutation acknowledgement carrying a boolean flag. */
function expectBooleanAck<Answer extends Record<Key, boolean>, Key extends keyof Answer & string>(
  key: Key,
): (answer: Answer) => number {
  return (answer: unknown) => {
    assertAck(isRecord(answer) && typeof answer[key] === "boolean", `Expected boolean ${key}.`);

    return 0;
  };
}

/**
 * Validates a batched purge acknowledgement and returns the positive remaining count, or 0 when done.
 * Jobs that a worker holds can still remain at the end (`done: true` with `left >= 0`).
 */
function readPurgeAck(answer: Schemas["PurgeQueueAnswer"]): number {
  const raw: unknown = answer;
  assertAck(
    isRecord(raw) &&
      typeof raw["done"] === "boolean" &&
      isNonNegativeInt(raw["deleted"]) &&
      isNonNegativeInt(raw["left"]),
    "Expected purge acknowledgement.",
  );

  if (raw["done"]) {
    return 0;
  }

  const left = raw["left"];
  assertAck(left > 0, "Expected positive remaining count while purge is not done.");

  return left;
}

/** What the server has so far. */
type Ready =
  | keyof Changes
  | "countJobs"
  | "countTorrents"
  | "health"
  | "jobs"
  | "pathGroups"
  | "queueMetrics"
  | "searchFiles"
  | "searchTorrents"
  | "suggestPaths"
  | "suggestTags"
  | "torrent"
  | "torrentFiles"
  | "torrentMetrics"
  | "version";

export const json: Backend<Ready> = {
  failure,
  operations: {
    changeTags: post(
      "/api/torrents/tags",
      (request) => ({ change: tagChange(request), infoHashes: request.infoHashes }),
      expectCountAck("changed"),
    ),
    countJobs: post(
      "/api/queue/jobs",
      () => ({ limit: 1 }),
      ({ counts, total }) => ({ status: jobCounts(counts).status, total }),
    ),
    countTorrents: post(
      "/api/torrents/search",
      () => ({ limit: 1 }),
      ({ total }) => ({ count: total.count, isEstimate: total.isEstimate }),
    ),
    deleteTorrents: post(
      "/api/torrents/delete",
      ({ torrents }) => ({
        // The server can't tell one without a time from another one, and then says no.
        torrents: torrents.map(({ createdAt, infoHash }) => ({
          createdAt: createdAt ?? "",
          infoHash,
        })),
      }),
      expectCountAck("deleted"),
    ),
    health: get("/api/health", ({ checks, status, workers }) => ({
      checks: checks.map(({ checkedAt, error, key, status }) => ({
        checkedAt: checkedAt ?? null,
        error: error ?? null,
        key,
        status,
      })),
      status,
      workers: workers.map(({ key, started }) => ({ key, started })),
    })),
    jobs: post(
      "/api/queue/jobs",
      ({ filters: { queues, statuses }, limit, order, page }) => ({
        filters: { queue: unlessEmpty(queues), status: unlessEmpty(statuses) },
        limit,
        order: { by: JOB_ORDERS[order.field], descending: order.descending },
        page,
      }),
      ({ counts, hasNextPage, items, total }) => ({
        counts: jobCounts(counts),
        hasNextPage,
        items: items.map(job),
        total,
      }),
      // QueueJobsRequest.page in OpenAPI. The answer counts the next row even here.
      { lastPage: 10_000 },
    ),
    pathGroups: post(
      "/api/files/paths/search",
      ({ limit, page, path }) => ({ limit, page, query: path }),
      (answer) => ({
        hasNextPage: answer.hasNextPage,
        items: answer.items.map(({ infoHashes, path }) => ({ infoHashes, path })),
        moreMatch: moreMatch(answer),
      }),
    ),
    purgeJobs: post(
      "/api/queue/purge",
      ({ queues, statuses }) => ({
        queues: unlessEmpty(queues) ?? null,
        statuses: unlessEmpty(statuses) ?? null,
      }),
      readPurgeAck,
    ),
    queueMetrics: post(
      "/api/queue/metrics",
      ({ bucketDuration, lastSeconds, queue }) => ({
        bucket: bucketDuration,
        from: lastSeconds === null ? undefined : secondsAgo(lastSeconds),
        queue: queue ? [queue] : undefined,
      }),
      ({ buckets }) =>
        buckets.map(({ count, createdAt, queue, ranAt, status, waitedSeconds }) => ({
          count,
          createdAtBucket: createdAt,
          queue,
          ranAtBucket: ranAt ?? null,
          status,
          waitedSeconds: waitedSeconds ?? null,
        })),
    ),
    reprocessMany: post(
      "/api/queue/reprocess",
      ({ lookup, rematch, torrents }) => ({
        rematch,
        requestId: newId(),
        search: lookup,
        torrents: whichTorrents(torrents),
      }),
      expectBooleanAck("queued"),
    ),
    reprocessTorrents: post(
      "/api/torrents/reprocess",
      ({ infoHashes, lookup, rematch }) => ({ infoHashes, rematch, search: lookup }),
      expectCountAck("queued"),
    ),
    searchFiles: post(
      "/api/files/search",
      ({ limit, order: { descending, field }, page, query, size }) => ({
        limit,
        order: { by: FILE_ORDERS[field], descending },
        page,
        query: query || undefined,
        size: size.max === undefined && size.min === undefined ? undefined : size,
      }),
      (answer) => ({
        hasNextPage: answer.hasNextPage,
        items: answer.items.map(fileItem),
        moreMatch: moreMatch(answer),
        total: { count: answer.total.count, isEstimate: answer.total.isEstimate },
      }),
    ),
    searchTorrents: post("/api/torrents/search", searchBody, torrentPage),
    suggestPaths: post(
      "/api/files/paths/suggest",
      ({ limit, prefix }) => ({ limit, prefix }),
      ({ suggestions }) => suggestions,
    ),
    suggestTags: post(
      "/api/torrents/tags/suggest",
      ({ exclude, prefix }) => ({
        exclude: unlessEmpty(exclude.slice(0, MOST_EXCLUDED_TAGS)),
        prefix,
      }),
      ({ suggestions }) => suggestions.map(({ count, name }) => ({ count, name })),
    ),
    torrent: post(
      "/api/torrents/detail",
      ({ infoHash }) => ({ infoHash }),
      ({ torrent }) => (torrent ? torrentDetail(torrent) : null),
    ),
    torrentFiles: post(
      "/api/torrents/files",
      ({ infoHash, limit }) => ({ infoHash, limit, order: { by: "index" } }),
      ({ files }) => ({
        items:
          files?.items.map(({ fileType, index, path, size }) => ({
            fileType: fileType ?? null,
            index,
            path,
            size,
          })) ?? [],
        listed: files?.listed ?? 0,
      }),
    ),
    torrentMetrics: post(
      "/api/torrents/metrics",
      ({ bucketDuration, lastSeconds, source }) => ({
        bucket: bucketDuration,
        from: lastSeconds === null ? undefined : secondsAgo(lastSeconds),
        source: source ? [source] : undefined,
      }),
      ({ buckets, sources }) => ({
        buckets: buckets.map(({ at, count, source, updated }) => ({
          bucket: at,
          count,
          source,
          updated,
        })),
        sources: sources.map(({ key, name }) => ({ key, name })),
      }),
    ),
    version: get("/api/version", ({ version }) => version),
  },
  timeLimitMs: TIME_LIMIT_MS,
};
