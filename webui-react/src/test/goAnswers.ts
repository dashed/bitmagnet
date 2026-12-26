// Answers of Go's GraphQL server, one with something in each part.

import type {
  HealthCheckQuery,
  QueueJobsQuery,
  QueueMetricsQuery,
  TorrentContentCountQuery,
  TorrentContentSearchQuery,
  TorrentDetailQuery,
  TorrentFilesQuery,
  TorrentMetricsQuery,
  VersionQuery,
} from "../graphql/generated/graphql";

export type SearchAnswer = TorrentContentSearchQuery;

export const INFO_HASH = "0123456789abcdef0123456789abcdef01234567";

export const healthAnswer = {
  health: {
    checks: [
      {
        error: null,
        key: "database",
        status: "up",
        timestamp: "2026-07-10T12:00:00Z",
      },
    ],
    status: "up",
  },
  workers: {
    listAll: {
      workers: [
        {
          key: "queue-worker",
          started: true,
        },
      ],
    },
  },
} satisfies HealthCheckQuery;

export const queueJobsAnswer = {
  queue: {
    jobs: {
      aggregations: {
        queue: [
          {
            count: 1,
            label: "Process torrent",
            value: "process_torrent",
          },
        ],
        status: [
          {
            count: 1,
            label: "Pending",
            value: "pending",
          },
        ],
      },
      hasNextPage: false,
      items: [
        {
          createdAt: "2026-07-10T11:45:00Z",
          error: null,
          id: "job-accessibility-1",
          maxRetries: 3,
          payload: '{"infoHash":"0123456789abcdef0123456789abcdef01234567"}',
          priority: 10,
          queue: "process_torrent",
          ranAt: null,
          retries: 0,
          runAfter: "2026-07-10T12:00:00Z",
          status: "pending",
        },
      ],
      totalCount: 1,
    },
  },
} satisfies QueueJobsQuery;

export const queueMetricsAnswer = {
  queue: {
    metrics: {
      buckets: [
        {
          count: 1,
          createdAtBucket: "2026-07-10T11:00:00Z",
          latency: "1.25",
          queue: "process_torrent",
          ranAtBucket: null,
          status: "pending",
        },
      ],
    },
  },
} satisfies QueueMetricsQuery;

export const torrentCountAnswer = {
  torrentContent: {
    search: { totalCount: 731, totalCountIsEstimate: false },
  },
} satisfies TorrentContentCountQuery;

export const searchAnswer = {
  torrentContent: {
    search: {
      aggregations: {
        contentType: [
          {
            count: 1,
            isEstimate: false,
            label: "Movie",
            value: "movie",
          },
        ],
        genre: [
          {
            count: 1,
            isEstimate: false,
            label: "Science fiction",
            value: "science-fiction",
          },
        ],
        language: [
          {
            count: 1,
            isEstimate: false,
            label: "English",
            value: "en",
          },
        ],
        torrentFileType: [
          {
            count: 1,
            isEstimate: false,
            label: "Video",
            value: "video",
          },
        ],
        torrentSource: [
          {
            count: 1,
            isEstimate: false,
            label: "DHT",
            value: "dht",
          },
        ],
        torrentTag: [
          {
            count: 1,
            isEstimate: false,
            label: "Featured",
            value: "featured",
          },
        ],
        videoResolution: [
          {
            count: 1,
            isEstimate: false,
            label: "1080p",
            value: "V1080p",
          },
        ],
        videoSource: [
          {
            count: 1,
            isEstimate: false,
            label: "Web download",
            value: "WEBDL",
          },
        ],
      },
      hasNextPage: false,
      items: [
        {
          contentType: "movie",
          dhtFirstSeenAt: "2026-07-09T10:00:00Z",
          dhtLastSeenAt: "2026-07-10T10:00:00Z",
          dhtSeenCount: 8,
          id: `${INFO_HASH}:movie:?:?`,
          infoHash: INFO_HASH,
          leechers: 3,
          publishedAt: "2026-07-08T10:00:00Z",
          seeders: 42,
          title: "Accessibility Demo Torrent",
          torrent: {
            createdAt: "2026-07-09T10:00:00.123456Z",
            fileExtensions: ["mkv", "srt", "nfo", "jpg", "txt", "sub"],
            filesCount: 2,
            magnetUri: `magnet:?xt=urn:btih:${INFO_HASH}`,
            name: "Accessibility Demo Torrent",
            singleFile: false,
            size: 1_500_000_000,
          },
        },
      ],
      totalCount: 1,
      totalCountIsEstimate: false,
    },
  },
} satisfies TorrentContentSearchQuery;

export const emptySearchAnswer = {
  torrentContent: {
    search: {
      aggregations: {
        contentType: [],
        genre: [],
        language: [],
        torrentFileType: [],
        torrentSource: [],
        torrentTag: [],
        videoResolution: [],
        videoSource: [],
      },
      hasNextPage: false,
      items: [],
      totalCount: 0,
      totalCountIsEstimate: false,
    },
  },
} satisfies TorrentContentSearchQuery;

export const torrentDetailAnswer = {
  torrentContent: {
    search: {
      items: [
        {
          content: {
            attributes: [],
            collections: [
              {
                name: "Science fiction",
                type: "genre",
              },
            ],
            externalLinks: [
              {
                metadataSource: {
                  key: "tmdb",
                  name: "TMDB",
                },
                url: "https://www.themoviedb.org/movie/1",
              },
            ],
            originalLanguage: {
              id: "en",
              name: "English",
            },
            originalTitle: "Accessibility Demo Original",
            overview: "A populated torrent used to exercise the detail page.",
            releaseDate: "2026-07-01",
            releaseYear: 2026,
            title: "Accessibility Demo Torrent",
            voteAverage: 8.2,
            voteCount: 125,
          },
          contentType: "movie",
          dhtFirstSeenAt: "2026-07-09T10:00:00Z",
          dhtLastSeenAt: "2026-07-10T10:00:00Z",
          dhtSeenCount: 8,
          episodes: {
            label: "S01",
          },
          infoHash: INFO_HASH,
          languages: [
            {
              id: "en",
              name: "English",
            },
          ],
          leechers: 3,
          publishedAt: "2026-07-08T10:00:00Z",
          seeders: 42,
          title: "Accessibility Demo Torrent",
          torrent: {
            createdAt: "2026-07-09T10:00:00.123456Z",
            filesCount: 2,
            filesStatus: "multi",
            fileType: "video",
            magnetUri: `magnet:?xt=urn:btih:${INFO_HASH}`,
            name: "Accessibility.Demo.2026",
            size: 1_500_000_000,
            sources: [
              {
                firstSeenAt: "2026-07-09T10:00:00Z",
                key: "dht",
                lastSeenAt: "2026-07-10T10:00:00Z",
                name: "DHT",
                seenCount: 8,
              },
            ],
          },
        },
      ],
    },
  },
} satisfies TorrentDetailQuery;

export const torrentFilesAnswer = {
  torrent: {
    files: {
      hasNextPage: false,
      items: [
        {
          fileType: "video",
          index: 0,
          path: "Accessibility.Demo.2026/movie.mkv",
          size: 1_499_000_000,
        },
        {
          fileType: "subtitles",
          index: 1,
          path: "Accessibility.Demo.2026/movie.en.srt",
          size: 1_000_000,
        },
      ],
      totalCount: 2,
    },
  },
} satisfies TorrentFilesQuery;

export const torrentMetricsAnswer = {
  torrent: {
    listSources: {
      sources: [
        {
          key: "dht",
          name: "DHT",
        },
      ],
    },
    metrics: {
      buckets: [
        {
          bucket: "2026-07-10T11:00:00Z",
          count: 2,
          source: "dht",
          updated: false,
        },
      ],
    },
  },
} satisfies TorrentMetricsQuery;

export const versionAnswer = {
  version: "v0.0.0-test",
} satisfies VersionQuery;
