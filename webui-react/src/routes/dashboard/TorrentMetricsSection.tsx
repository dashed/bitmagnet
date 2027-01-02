import { lazy, Suspense, useMemo, useState } from "react";
import { useTranslation } from "react-i18next";

import { type MetricsBucketDuration, type TorrentMetricsBucket, useQuestion } from "../../api";
import { MetricsControls } from "../../metrics/MetricsControls";
import {
  getTimeframeSeconds,
  metricAutoRefreshSeconds,
  metricTimeframes,
  normalizeTorrentMetrics,
  type MetricAutoRefreshInterval,
  type MetricBucketMultiplier,
  type MetricTimeframe,
  type TorrentMetricEvent,
} from "../../metrics/normalize";
import styles from "../DashboardPage.module.css";

const TimelineChart = lazy(() =>
  import("../../metrics/charts").then((module) => ({
    default: module.TimelineChart,
  })),
);

const EMPTY_TORRENT_METRIC_BUCKETS: TorrentMetricsBucket[] = [];
/** "All" reads the maintained daily rollup table, so only daily buckets are offered for it. */
const DAILY_ONLY_BUCKET_DURATIONS = ["day"] as const satisfies readonly MetricsBucketDuration[];

function getErrorMessage(error: unknown) {
  if (error instanceof Error) {
    return error.message;
  }

  if (typeof error === "string") {
    return error;
  }

  return null;
}

export function TorrentMetricsSection() {
  const { t } = useTranslation();
  const [timeframe, setTimeframe] = useState<MetricTimeframe>("hours_1");
  const [bucketDuration, setBucketDuration] = useState<MetricsBucketDuration>("minute");
  const [bucketMultiplier, setBucketMultiplier] = useState<MetricBucketMultiplier>(1);
  const [selectedSource, setSelectedSource] = useState<string | null>(null);
  const [selectedEvent, setSelectedEvent] = useState<TorrentMetricEvent | null>(null);
  const [autoRefresh, setAutoRefresh] = useState<MetricAutoRefreshInterval>("seconds_10");
  const effectiveBucketDuration: MetricsBucketDuration =
    timeframe === "all" ? "day" : bucketDuration;
  const {
    answer: metrics,
    answeredAt,
    error: metricsError,
    isError: isMetricsError,
    isFetching: isMetricsFetching,
    isPending: isMetricsPending,
    refetch: refetchMetrics,
  } = useQuestion(
    "torrentMetrics",
    {
      bucketDuration: effectiveBucketDuration,
      lastSeconds: getTimeframeSeconds(timeframe),
      source: selectedSource,
    },
    { keepPrevious: true, refreshSeconds: metricAutoRefreshSeconds[autoRefresh] },
  );
  const metricsUpdatedAt = answeredAt > 0 ? answeredAt : undefined;
  const lastUpdatedAt = metricsUpdatedAt ? new Date(metricsUpdatedAt) : undefined;
  const sourceOptions = useMemo(
    () =>
      (metrics?.sources ?? []).map((source) => ({
        label: source.name,
        value: source.key,
      })),
    [metrics],
  );
  const eventOptions = useMemo(
    () =>
      [
        {
          defaultLabel: "Created",
          value: "created",
        },
        {
          defaultLabel: "Updated",
          value: "updated",
        },
      ].map((event) => ({
        label: t(`metrics.events.${event.value}`),
        value: event.value,
      })),
    [t],
  );
  const rawBuckets = metrics?.buckets ?? EMPTY_TORRENT_METRIC_BUCKETS;
  const normalizedMetrics = useMemo(
    () =>
      normalizeTorrentMetrics(rawBuckets, {
        duration: effectiveBucketDuration,
        event: selectedEvent,
        multiplier: bucketMultiplier,
        now: metricsUpdatedAt ?? new Date(),
        source: selectedSource,
        timeframe,
      }),
    [
      bucketMultiplier,
      effectiveBucketDuration,
      metricsUpdatedAt,
      rawBuckets,
      selectedEvent,
      selectedSource,
      timeframe,
    ],
  );

  return (
    <section aria-labelledby="dashboard-torrent-metrics-title" className={styles["metricsPanel"]}>
      <div className={styles["sectionHeader"]}>
        <div>
          <h2 id="dashboard-torrent-metrics-title">{t("dash.torrentMetrics.title")}</h2>
          <p>
            {t("dash.torrentMetrics.eventsInRange", {
              count: normalizedMetrics.total,
            })}
          </p>
        </div>
      </div>

      <MetricsControls
        autoRefresh={autoRefresh}
        bucketDuration={effectiveBucketDuration}
        bucketDurations={timeframe === "all" ? DAILY_ONLY_BUCKET_DURATIONS : undefined}
        bucketMultiplier={bucketMultiplier}
        bucketMultiplierPlaceholder={normalizedMetrics.bucketParams.multiplier}
        disabled={isMetricsPending && !metrics}
        eventFilter={{
          allLabel: t("metrics.controls.allEvents"),
          label: t("metrics.controls.event"),
          onChange: (value) => setSelectedEvent(value as TorrentMetricEvent | null),
          options: eventOptions,
          value: selectedEvent,
        }}
        lastUpdatedAt={lastUpdatedAt}
        loading={isMetricsFetching}
        onAutoRefreshChange={setAutoRefresh}
        onBucketDurationChange={(value) => {
          setBucketDuration(value);
          setBucketMultiplier("AUTO");
        }}
        onBucketMultiplierChange={setBucketMultiplier}
        onRefresh={() => {
          void refetchMetrics();
        }}
        onTimeframeChange={(value) => {
          setTimeframe(value);
          if (value === "all") {
            setBucketDuration("day");
            setBucketMultiplier("AUTO");
          }
        }}
        scopeFilter={{
          allLabel: t("metrics.controls.allSources"),
          label: t("metrics.controls.source"),
          onChange: setSelectedSource,
          options: sourceOptions,
          value: selectedSource,
        }}
        timeframe={timeframe}
        timeframes={metricTimeframes}
      />

      {isMetricsError ? (
        <div className={styles["inlineError"]} role="alert">
          <strong>{t("dash.torrentMetrics.errorTitle")}</strong>
          <span>{getErrorMessage(metricsError) ?? t("dash.errorBody")}</span>
          <button
            onClick={() => {
              void refetchMetrics();
            }}
            type="button"
          >
            {t("dash.retry")}
          </button>
        </div>
      ) : null}

      <Suspense
        fallback={
          <div className={styles["chartFallback"]}>{t("dash.torrentMetrics.loadingCharts")}</div>
        }
      >
        <TimelineChart points={normalizedMetrics.points} series={normalizedMetrics.eventSeries} />
      </Suspense>
    </section>
  );
}
