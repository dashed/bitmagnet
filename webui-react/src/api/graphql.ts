// Go's GraphQL server. It goes when Go goes (#42), with `src/graphql`.

import {
  CollapsePathsDocument,
  FileSearchDocument,
  HealthCheckDocument,
  PathTypeaheadDocument,
  QueueEnqueueReprocessTorrentsBatchDocument,
  QueueJobsDocument,
  QueueMetricsDocument,
  QueuePurgeJobsDocument,
  TorrentContentCountDocument,
  TorrentContentSearchDocument,
  TorrentDeleteDocument,
  TorrentDeleteTagsDocument,
  TorrentDetailDocument,
  TorrentFilesDocument,
  TorrentMetricsDocument,
  TorrentPutTagsDocument,
  TorrentReprocessDocument,
  TorrentSetTagsDocument,
  TorrentSuggestTagsDocument,
  VersionDocument,
  type QueueJobsQuery,
  type TorrentContentFacetsInput,
  type TorrentContentSearchQuery,
  type TorrentDetailQuery,
  type TypedDocumentString,
} from "../graphql/generated/graphql";
import { type Backend, type HttpRequest, type Operation, secondsAgo, unlessEmpty } from "./backend";
import { type Failure, OTHER_SERVER } from "./failure";
import type {
  Content,
  ContentLookup,
  FacetCount,
  JobCounts,
  JobStatus,
  TorrentDetail,
  TorrentFacet,
  TorrentPage,
  TorrentSearch,
} from "./types";

function post(document: { toString: () => string }, variables: object): HttpRequest {
  return { body: { query: document.toString(), variables }, method: "POST", path: "/graphql" };
}

function operation<Request, Answer, Data, Variables extends object>(
  document: TypedDocumentString<Data, Variables>,
  variables: (request: Request) => Variables,
  read: (data: Data, request: Request) => Answer,
): Operation<Request, Answer> {
  return {
    ask: (request) => post(document, variables(request)),
    read: (body, request) => read((body as { data: Data }).data, request),
  };
}

/** Go does a change at once. */
const done = () => 0;

/** The browsers' own limit, as long as Go has none. */
const TIME_LIMIT_MS = 300_000;

function failure(status: number, body: unknown): Failure | null {
  if (status === 404 || status === 405) {
    return OTHER_SERVER;
  }

  const { data, errors } = (body ?? {}) as { data?: unknown; errors?: { message?: string }[] };

  if (status < 400 && data && !errors?.length) {
    return null;
  }

  return {
    message: errors?.[0]?.message ?? `The server answered with the status ${status}.`,
    // Without an error of Go's this comes from something in between, such as a proxy.
    reason: errors?.length ? "refused" : "unclear",
    // Go doesn't say. It gives these when the request itself is wrong.
    temporary: status < 400 || status >= 500,
  };
}

// The torrent search

function facetsInput({ facets, filters }: TorrentSearch): TorrentContentFacetsInput {
  const facet = <Value>(name: TorrentFacet, filter: Value[] | undefined) =>
    facets.includes(name) || filter ? { aggregate: facets.includes(name), filter } : undefined;

  return {
    contentType: facet("content_type", filters.content_type),
    genre: facet("genre", filters.genre),
    language: facet("language", filters.language),
    publishedAt: filters.publishedAt,
    sizeRange: filters.size,
    torrentFileType: facet("file_type", filters.file_type),
    torrentSource: facet("torrent_source", filters.torrent_source),
    torrentTag: facet("torrent_tag", filters.torrent_tag),
    videoResolution: facet("video_resolution", filters.video_resolution),
    videoSource: facet("video_source", filters.video_source),
  };
}

type SearchResult = TorrentContentSearchQuery["torrentContent"]["search"];
type Aggregation = Omit<FacetCount, "value"> & { value?: string | null };

function facetCounts(aggregations: SearchResult["aggregations"]): TorrentPage["facets"] {
  const counts = (values: Aggregation[] | null | undefined) =>
    values?.map(({ count, isEstimate, label, value }) => ({
      count,
      isEstimate,
      label,
      value: value ?? null,
    }));

  return {
    content_type: counts(aggregations.contentType),
    file_type: counts(aggregations.torrentFileType),
    genre: counts(aggregations.genre),
    language: counts(aggregations.language),
    torrent_source: counts(aggregations.torrentSource),
    torrent_tag: counts(aggregations.torrentTag),
    video_resolution: counts(aggregations.videoResolution),
    video_source: counts(aggregations.videoSource),
  };
}

function torrentPage(result: SearchResult): TorrentPage {
  return {
    backend: null,
    facets: facetCounts(result.aggregations),
    fallback: null,
    hasNextPage: result.hasNextPage ?? false,
    incomplete: [],
    items: result.items.map((item) => ({
      contentType: item.contentType ?? null,
      dhtFirstSeenAt: item.dhtFirstSeenAt ?? null,
      dhtLastSeenAt: item.dhtLastSeenAt ?? null,
      dhtSeenCount: item.dhtSeenCount,
      id: item.id,
      infoHash: item.infoHash,
      leechers: item.leechers ?? null,
      publishedAt: item.publishedAt,
      seeders: item.seeders ?? null,
      title: item.title,
      torrent: {
        createdAt: item.torrent.createdAt,
        fileExtensions: item.torrent.fileExtensions,
        filesCount: item.torrent.filesCount ?? null,
        magnetUri: item.torrent.magnetUri,
        name: item.torrent.name,
        singleFile: item.torrent.singleFile ?? false,
        size: item.torrent.size,
      },
    })),
    total: { count: result.totalCount, isEstimate: result.totalCountIsEstimate },
  };
}

// One torrent

type DetailItem = TorrentDetailQuery["torrentContent"]["search"]["items"][number];

function content(from: NonNullable<DetailItem["content"]>): Content {
  return {
    attributes: from.attributes.map(({ key, source, value }) => ({ key, source, value })),
    collections: from.collections.map(({ name, type }) => ({ name, type })),
    externalLinks: from.externalLinks.map(({ metadataSource: { key, name }, url }) => ({
      key,
      name,
      url,
    })),
    originalLanguage: from.originalLanguage
      ? { id: from.originalLanguage.id, name: from.originalLanguage.name }
      : null,
    originalTitle: from.originalTitle ?? null,
    overview: from.overview ?? null,
    releaseDate: from.releaseDate ?? null,
    releaseYear: from.releaseYear ?? null,
    title: from.title,
    voteAverage: from.voteAverage ?? null,
    voteCount: from.voteCount ?? null,
  };
}

function torrentDetail(item: DetailItem): TorrentDetail {
  const { torrent } = item;

  return {
    // Go only finds torrents that the classifier has looked at.
    classified: {
      content: item.content ? content(item.content) : null,
      contentType: item.contentType ?? null,
      episodes: item.episodes?.label || null,
      languages: item.languages?.map(({ id, name }) => ({ id, name })) ?? [],
      title: item.title,
    },
    createdAt: torrent.createdAt,
    dhtFirstSeenAt: item.dhtFirstSeenAt ?? null,
    dhtLastSeenAt: item.dhtLastSeenAt ?? null,
    dhtSeenCount: item.dhtSeenCount,
    filesCount: torrent.filesCount ?? null,
    filesStatus: torrent.filesStatus,
    fileType: torrent.fileType ?? null,
    infoHash: item.infoHash,
    leechers: item.leechers ?? null,
    magnetUri: torrent.magnetUri,
    name: torrent.name,
    publishedAt: item.publishedAt,
    seeders: item.seeders ?? null,
    size: torrent.size,
    // Go has them in any order.
    sources: torrent.sources
      .map(({ firstSeenAt, key, lastSeenAt, name, seenCount }) => ({
        firstSeenAt,
        key,
        lastSeenAt,
        name,
        seenCount,
      }))
      .sort((one, other) => (one.key < other.key ? -1 : 1)),
  };
}

// The rest

const offset = (page: number, limit: number) => Math.max(0, page - 1) * limit;

/** What each letter stands for, in the way that Go writes a duration: `P1M2DT3M4.5S`. */
const SECONDS = {
  date: { D: 86_400, M: 730 * 3600, W: 7 * 86_400, Y: 365 * 86_400 },
  time: { H: 3600, M: 60, S: 1 },
};

/** To the microsecond, as the database has it. */
function seconds(duration: string): number {
  const [date = "", time = ""] = duration.split("T");
  const sum = (part: string, lengths: Record<string, number>) =>
    [...part.matchAll(/([\d.]+)([A-Z])/g)].reduce(
      (all, [, count, letter]) => all + Number(count) * (lengths[letter ?? ""] ?? Number.NaN),
      0,
    );

  return Math.round((sum(date, SECONDS.date) + sum(time, SECONDS.time)) * 1e6) / 1e6;
}

const lookup = (where: ContentLookup) => ({
  apisDisabled: where !== "apis",
  localSearchDisabled: where === "none",
});

/** In the order of the JSON API. */
const STATUSES: readonly JobStatus[] = ["pending", "retry", "failed", "processed"];

function jobCounts(from: QueueJobsQuery["queue"]["jobs"]["aggregations"]): JobCounts {
  return {
    queue: from.queue?.map(({ count, value }) => ({ count, value })) ?? [],
    status:
      from.status
        ?.map(({ count, value }) => ({ count, value }))
        .sort((one, other) => STATUSES.indexOf(one.value) - STATUSES.indexOf(other.value)) ?? [],
  };
}

const TAG_CHANGES = {
  delete: TorrentDeleteTagsDocument,
  put: TorrentPutTagsDocument,
  set: TorrentSetTagsDocument,
};

export const graphql: Backend = {
  failure,
  operations: {
    changeTags: {
      ask: ({ change, infoHashes, tags }) =>
        post(TAG_CHANGES[change], { infoHashes, tagNames: tags }),
      read: done,
    },
    countJobs: operation(
      QueueJobsDocument,
      () => ({
        input: {
          facets: { queue: { aggregate: true }, status: { aggregate: true } },
          hasNextPage: false,
          limit: 1,
          orderBy: [{ descending: true, field: "created_at" as const }],
          page: 1,
          totalCount: true,
        },
      }),
      ({ queue: { jobs } }) => ({
        status: jobCounts(jobs.aggregations).status,
        total: jobs.totalCount,
      }),
    ),
    countTorrents: operation(
      TorrentContentCountDocument,
      () => ({}),
      ({ torrentContent: { search } }) => ({
        count: search.totalCount,
        isEstimate: search.totalCountIsEstimate,
      }),
    ),
    deleteTorrents: operation(
      TorrentDeleteDocument,
      ({ torrents }) => ({ infoHashes: torrents.map(({ infoHash }) => infoHash) }),
      done,
    ),
    health: operation(
      HealthCheckDocument,
      () => ({}),
      ({ health, workers }) => ({
        checks: health.checks.map(({ error, key, status, timestamp }) => ({
          // Go has no other word for never.
          checkedAt: timestamp.startsWith("0001-01-01") ? null : timestamp,
          error: error ?? null,
          key,
          status,
        })),
        status: health.status,
        workers: workers.listAll.workers.map(({ key, started }) => ({ key, started })),
      }),
    ),
    jobs: operation(
      QueueJobsDocument,
      ({ filters, limit, order, page }) => ({
        input: {
          facets: {
            queue: { aggregate: true, filter: unlessEmpty(filters.queues) },
            status: { aggregate: true, filter: unlessEmpty(filters.statuses) },
          },
          hasNextPage: true,
          limit,
          orderBy:
            order.field === "created_at"
              ? [order]
              : [order, { descending: order.descending, field: "created_at" as const }],
          page,
          totalCount: true,
        },
      }),
      ({ queue: { jobs } }) => ({
        counts: jobCounts(jobs.aggregations),
        hasNextPage: jobs.hasNextPage ?? false,
        items: jobs.items.map((job) => ({
          createdAt: job.createdAt,
          error: job.error ?? null,
          id: job.id,
          maxRetries: job.maxRetries,
          payload: job.payload,
          priority: job.priority,
          queue: job.queue,
          ranAt: job.ranAt ?? null,
          retries: job.retries,
          runAfter: job.runAfter,
          status: job.status,
        })),
        total: jobs.totalCount,
      }),
    ),
    pathGroups: operation(
      CollapsePathsDocument,
      ({ limit, page, path }) => ({
        input: { limit, offset: offset(page, limit), queryString: path },
      }),
      ({ torrentContent: { collapsePaths } }, { limit }) => ({
        // Go doesn't say. After a full page there may be another one.
        hasNextPage: collapsePaths.groups.length >= limit,
        items: collapsePaths.groups.map(({ infoHashes, path }) => ({ infoHashes, path })),
        moreMatch: false,
      }),
    ),
    purgeJobs: operation(
      QueuePurgeJobsDocument,
      ({ queues, statuses }) => ({
        input: { queues: unlessEmpty(queues), statuses: unlessEmpty(statuses) },
      }),
      done,
    ),
    queueMetrics: operation(
      QueueMetricsDocument,
      ({ bucketDuration, lastSeconds, queue }) => ({
        input: {
          bucketDuration,
          queues: queue ? [queue] : undefined,
          startTime: lastSeconds === null ? undefined : secondsAgo(lastSeconds),
        },
      }),
      ({ queue: { metrics } }) =>
        metrics.buckets.map((bucket) => ({
          count: bucket.count,
          createdAtBucket: bucket.createdAtBucket,
          queue: bucket.queue,
          ranAtBucket: bucket.ranAtBucket ?? null,
          status: bucket.status,
          waitedSeconds: bucket.latency ? seconds(bucket.latency) : null,
        })),
    ),
    reprocessMany: operation(
      QueueEnqueueReprocessTorrentsBatchDocument,
      ({ lookup: where, rematch, torrents }) => ({
        input: {
          ...lookup(where),
          classifierRematch: rematch,
          contentTypes: typeof torrents === "string" ? undefined : torrents,
          orphans: torrents === "orphans" ? true : undefined,
          purge: false,
        },
      }),
      done,
    ),
    reprocessTorrents: operation(
      TorrentReprocessDocument,
      ({ infoHashes, lookup: where, rematch }) => ({
        input: { ...lookup(where), classifierRematch: rematch, infoHashes },
      }),
      done,
    ),
    searchFiles: operation(
      FileSearchDocument,
      ({ limit, order, page, query, size }) => ({
        input: {
          limit,
          maxSize: size.max,
          minSize: size.min,
          offset: offset(page, limit),
          query: query || undefined,
          sort: [order],
          totalCount: true,
        },
      }),
      ({ torrentContent: { fileSearch } }) => ({
        hasNextPage: fileSearch.hasNextPage,
        items: fileSearch.items.map(({ torrentContent: of, ...file }) => ({
          extension: file.extension,
          index: file.index,
          infoHash: file.infoHash,
          path: file.path,
          size: file.size,
          torrent: {
            dhtLastSeenAt: of.dhtLastSeenAt ?? null,
            leechers: of.leechers ?? null,
            magnetUri: of.torrent.magnetUri,
            name: of.torrent.name,
            seeders: of.seeders ?? null,
            title: of.title,
            updatedAt: of.updatedAt,
          },
        })),
        moreMatch: false,
        total: { count: fileSearch.totalCount, isEstimate: fileSearch.totalCountIsEstimate },
      }),
    ),
    searchTorrents: operation(
      TorrentContentSearchDocument,
      (search) => ({
        cached: !search.noCache,
        facets: facetsInput(search),
        hasNextPage: true,
        limit: search.limit,
        orderBy: [search.order],
        page: search.page,
        queryString: search.query || undefined,
        totalCount: true,
      }),
      ({ torrentContent }) => torrentPage(torrentContent.search),
    ),
    suggestPaths: operation(
      PathTypeaheadDocument,
      ({ limit, prefix }) => ({ input: { limit, prefix } }),
      ({ torrentContent }) => torrentContent.pathTypeahead.suggestions,
    ),
    suggestTags: operation(
      TorrentSuggestTagsDocument,
      ({ exclude, prefix }) => ({ input: { exclusions: exclude, prefix } }),
      ({ torrent }) => torrent.suggestTags.suggestions.map(({ count, name }) => ({ count, name })),
    ),
    torrent: operation(
      TorrentDetailDocument,
      ({ infoHash }) => ({ infoHashes: [infoHash], limit: 1 }),
      ({ torrentContent }) => {
        const [item] = torrentContent.search.items;

        return item ? torrentDetail(item) : null;
      },
    ),
    torrentFiles: operation(
      TorrentFilesDocument,
      ({ infoHash, limit }) => ({
        hasNextPage: false,
        infoHashes: [infoHash],
        limit,
        orderBy: [{ field: "index" as const }],
        totalCount: true,
      }),
      ({ torrent: { files } }) => ({
        items: files.items.map(({ fileType, index, path, size }) => ({
          fileType: fileType ?? null,
          index,
          path,
          size,
        })),
        listed: files.totalCount,
      }),
    ),
    torrentMetrics: operation(
      TorrentMetricsDocument,
      ({ bucketDuration, lastSeconds, source }) => ({
        input: {
          bucketDuration,
          sources: source ? [source] : undefined,
          startTime: lastSeconds === null ? undefined : secondsAgo(lastSeconds),
        },
      }),
      ({ torrent }) => ({
        buckets: torrent.metrics.buckets.map(({ bucket, count, source, updated }) => ({
          bucket,
          count,
          source,
          updated,
        })),
        sources: torrent.listSources.sources.map(({ key, name }) => ({ key, name })),
      }),
    ),
    version: operation(
      VersionDocument,
      () => ({}),
      ({ version }) => version,
    ),
  },
  timeLimitMs: TIME_LIMIT_MS,
};
