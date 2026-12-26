import type { ReactNode } from "react";
import { lazy, Suspense, useMemo, useState } from "react";
import { Link } from "@tanstack/react-router";
import { useTranslation } from "react-i18next";

import {
  type HealthStatus,
  type JobCounts,
  type JobStatus,
  type MetricsBucketDuration,
  type QueueMetricsBucket,
  useQuestion,
} from "../api";
import { MetricsControls } from "../metrics/MetricsControls";
import {
  getTimeframeSeconds,
  metricAutoRefreshSeconds,
  metricTimeframes,
  normalizeQueueMetrics,
  queueMetricStatuses,
  type MetricAutoRefreshInterval,
  type MetricBucketMultiplier,
  type MetricTimeframe,
  type QueueMetricEvent,
} from "../metrics/normalize";
import { formatIntEstimate } from "../utils/intEstimate";
import { TorrentMetricsSection } from "./dashboard/TorrentMetricsSection";
import { QUEUE_NAMES } from "./queue/constants";

import styles from "./DashboardPage.module.css";

const EMPTY_METRIC_BUCKETS: QueueMetricsBucket[] = [];

const TimelineChart = lazy(async () => {
  const module = await import("../metrics/charts");

  return {
    default: module.TimelineChart,
  };
});

type CardTone = "danger" | "neutral" | "success" | "warning";

type SummaryCardProps = {
  busy?: boolean;
  children?: ReactNode;
  meta?: string;
  title: string;
  tone?: CardTone;
  value: string;
};

type StatusCount = {
  count: number;
  status: JobStatus;
};

function formatCount(value: number, locale: string) {
  return value.toLocaleString(locale);
}

function getErrorMessage(error: unknown) {
  if (error instanceof Error) {
    return error.message;
  }

  if (typeof error === "string") {
    return error;
  }

  return null;
}

function getQueueStatusCounts(from: JobCounts["status"]): StatusCount[] {
  const counts = new Map(from.map(({ count, value }) => [value, count]));

  return queueMetricStatuses.map((status) => ({
    count: counts.get(status) ?? 0,
    status,
  }));
}

function getHealthTone(status: HealthStatus | undefined): CardTone {
  switch (status) {
    case "up":
      return "success";
    case "down":
      return "danger";
    case "inactive":
    case "unknown":
      return "warning";
    default:
      return "neutral";
  }
}

function getStatusTone(status: JobStatus): CardTone {
  switch (status) {
    case "processed":
      return "success";
    case "failed":
      return "danger";
    case "retry":
      return "warning";
    case "pending":
      return "neutral";
  }
}

function SummaryCard({
  busy = false,
  children,
  meta,
  title,
  tone = "neutral",
  value,
}: SummaryCardProps) {
  return (
    <article aria-busy={busy || undefined} className={styles["summaryCard"]} data-tone={tone}>
      <div className={styles["summaryTop"]}>
        <h2>{title}</h2>
        <span aria-hidden="true" className={styles["toneDot"]} />
      </div>
      <strong className={styles["summaryValue"]}>{value}</strong>
      {meta ? <p className={styles["summaryMeta"]}>{meta}</p> : null}
      {children}
    </article>
  );
}

export default function DashboardPage() {
  const { i18n, t } = useTranslation();
  const [timeframe, setTimeframe] = useState<MetricTimeframe>("hours_1");
  const [bucketDuration, setBucketDuration] = useState<MetricsBucketDuration>("hour");
  const [bucketMultiplier, setBucketMultiplier] = useState<MetricBucketMultiplier>("AUTO");
  const [selectedQueue, setSelectedQueue] = useState<string | null>(null);
  const [selectedEvent, setSelectedEvent] = useState<QueueMetricEvent | null>(null);
  const [autoRefresh, setAutoRefresh] = useState<MetricAutoRefreshInterval>("off");
  const locale = i18n.language;
  const loadingLabel = t("dash.loading");
  const unavailableLabel = t("dash.unavailable");

  const {
    answer: torrentTotal,
    isError: isTorrentTotalError,
    isFetching: isTorrentTotalFetching,
    isPending: isTorrentTotalPending,
  } = useQuestion("countTorrents", null);
  const {
    answer: queueJobs,
    isError: isQueueJobsError,
    isFetching: isQueueJobsFetching,
    isPending: isQueueJobsPending,
  } = useQuestion("countJobs", null);
  const {
    answer: health,
    isError: isHealthError,
    isFetching: isHealthFetching,
    isPending: isHealthPending,
  } = useQuestion("health", null);
  const {
    answer: queueMetricsBuckets,
    answeredAt: queueMetricsAnsweredAt,
    error: queueMetricsError,
    isError: isQueueMetricsError,
    isFetching: isQueueMetricsFetching,
    isPending: isQueueMetricsPending,
    refetch: refetchQueueMetrics,
  } = useQuestion(
    "queueMetrics",
    { bucketDuration, lastSeconds: getTimeframeSeconds(timeframe), queue: selectedQueue },
    { refreshSeconds: metricAutoRefreshSeconds[autoRefresh] },
  );

  const metricsUpdatedAt = queueMetricsAnsweredAt > 0 ? queueMetricsAnsweredAt : undefined;
  const lastUpdatedAt = metricsUpdatedAt ? new Date(metricsUpdatedAt) : undefined;
  const queueOptions = useMemo(
    () =>
      QUEUE_NAMES.map((queue) => ({
        label: queue,
        value: queue,
      })),
    [],
  );
  const eventOptions = useMemo(
    () =>
      [
        {
          defaultLabel: "Created",
          value: "created",
        },
        {
          defaultLabel: "Processed",
          value: "processed",
        },
        {
          defaultLabel: "Failed",
          value: "failed",
        },
      ].map((event) => ({
        label: t(`metrics.events.${event.value}`),
        value: event.value,
      })),
    [t],
  );
  const normalizedMetrics = useMemo(
    () =>
      normalizeQueueMetrics(queueMetricsBuckets ?? EMPTY_METRIC_BUCKETS, {
        duration: bucketDuration,
        event: selectedEvent,
        multiplier: bucketMultiplier,
        now: metricsUpdatedAt ?? new Date(),
        queues: selectedQueue ? [selectedQueue] : undefined,
        timeframe,
      }),
    [
      bucketDuration,
      bucketMultiplier,
      metricsUpdatedAt,
      queueMetricsBuckets,
      selectedEvent,
      selectedQueue,
      timeframe,
    ],
  );
  const torrentTotalValue = isTorrentTotalPending
    ? loadingLabel
    : isTorrentTotalError || !torrentTotal
      ? unavailableLabel
      : formatIntEstimate(torrentTotal.count, torrentTotal.isEstimate, 2, locale);
  const queueStatusCounts = getQueueStatusCounts(queueJobs?.status ?? []);
  const queueJobsValue = isQueueJobsPending
    ? loadingLabel
    : isQueueJobsError || !queueJobs
      ? unavailableLabel
      : formatCount(queueJobs.total, locale);
  const workers = health?.workers ?? [];
  const startedWorkers = workers.filter((worker) => worker.started).length;
  const healthValue = isHealthPending
    ? loadingLabel
    : isHealthError || !health
      ? unavailableLabel
      : t(`dash.health.status.${health.status}`);
  const metricEventCount = normalizedMetrics.totals.total;

  return (
    <section aria-labelledby="dashboard-title" className={styles["root"]}>
      <div className={styles["header"]}>
        <span className={styles["eyebrow"]}>{t("dash.eyebrow")}</span>
        <h1 id="dashboard-title">{t("dash.title")}</h1>
        <p>{t("dash.body")}</p>
      </div>

      <div className={styles["summaryGrid"]}>
        <SummaryCard
          busy={isTorrentTotalFetching}
          meta={
            torrentTotal?.isEstimate ? t("dash.torrents.estimateMeta") : t("dash.torrents.meta")
          }
          title={t("dash.torrents.title")}
          value={torrentTotalValue}
        />

        <SummaryCard
          busy={isQueueJobsFetching}
          meta={t("dash.queue.meta")}
          title={t("dash.queue.title")}
          value={queueJobsValue}
        >
          <ul aria-label={t("dash.queue.statusesLabel")} className={styles["statusList"]}>
            {queueStatusCounts.map(({ count, status }) => (
              <li className={styles["statusRow"]} data-tone={getStatusTone(status)} key={status}>
                <span>{t(`dash.queue.status.${status}`)}</span>
                <strong>{formatCount(count, locale)}</strong>
              </li>
            ))}
          </ul>
        </SummaryCard>

        <SummaryCard
          busy={isHealthFetching}
          meta={
            health
              ? `${formatCount(health.checks.length, locale)} ${t(
                  "dash.health.checksLabel",
                )}, ${formatCount(startedWorkers, locale)}/${formatCount(workers.length, locale)} ${t(
                  "dash.health.workersStartedLabel",
                )}`
              : t("dash.health.meta")
          }
          title={t("dash.health.title")}
          tone={getHealthTone(health?.status)}
          value={healthValue}
        />
      </div>

      <section aria-labelledby="dashboard-metrics-title" className={styles["metricsPanel"]}>
        <div className={styles["sectionHeader"]}>
          <div>
            <h2 id="dashboard-metrics-title">{t("dash.metrics.title")}</h2>
            <p>
              {formatCount(metricEventCount, locale)} {t("dash.metrics.eventsInRange")}
            </p>
          </div>
        </div>

        <MetricsControls
          autoRefresh={autoRefresh}
          bucketDuration={bucketDuration}
          bucketMultiplier={bucketMultiplier}
          bucketMultiplierPlaceholder={normalizedMetrics.bucketParams.multiplier}
          disabled={isQueueMetricsPending && !queueMetricsBuckets}
          eventFilter={{
            allLabel: t("metrics.controls.allEvents"),
            label: t("metrics.controls.event"),
            onChange: (value) => setSelectedEvent(value as QueueMetricEvent | null),
            options: eventOptions,
            value: selectedEvent,
          }}
          lastUpdatedAt={lastUpdatedAt}
          loading={isQueueMetricsFetching}
          onAutoRefreshChange={setAutoRefresh}
          onBucketDurationChange={(value) => {
            setBucketDuration(value);
            setBucketMultiplier("AUTO");
          }}
          onBucketMultiplierChange={setBucketMultiplier}
          onRefresh={() => {
            void refetchQueueMetrics();
          }}
          onTimeframeChange={setTimeframe}
          scopeFilter={{
            allLabel: t("metrics.controls.allQueues"),
            label: t("metrics.controls.queue"),
            onChange: setSelectedQueue,
            options: queueOptions,
            value: selectedQueue,
          }}
          timeframe={timeframe}
          timeframes={metricTimeframes}
        />

        {isQueueMetricsError ? (
          <div className={styles["inlineError"]} role="alert">
            <strong>{t("dash.metrics.errorTitle")}</strong>
            <span>{getErrorMessage(queueMetricsError) ?? t("dash.errorBody")}</span>
            <button
              onClick={() => {
                void refetchQueueMetrics();
              }}
              type="button"
            >
              {t("dash.retry")}
            </button>
          </div>
        ) : null}

        <Suspense fallback={<div className={styles["chartFallback"]}>{loadingLabel}</div>}>
          <TimelineChart
            latencySeries={normalizedMetrics.latencySeries}
            points={normalizedMetrics.points}
            series={normalizedMetrics.eventSeries}
          />
        </Suspense>
      </section>

      <TorrentMetricsSection />

      <section aria-labelledby="dashboard-links-title" className={styles["linksSection"]}>
        <div className={styles["sectionHeader"]}>
          <h2 id="dashboard-links-title">{t("dash.links.title")}</h2>
        </div>
        <div className={styles["linkGrid"]}>
          <Link className={styles["quickLink"]} to="/queue">
            <strong>{t("dash.links.queue.title")}</strong>
            <span>{t("dash.links.queue.body")}</span>
          </Link>
          <Link className={styles["quickLink"]} to="/health">
            <strong>{t("dash.links.health.title")}</strong>
            <span>{t("dash.links.health.body")}</span>
          </Link>
        </div>
      </section>
    </section>
  );
}
