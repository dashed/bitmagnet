import { Button, SegmentedControl, Select, Text } from "@mantine/core";
import { useId, useMemo } from "react";
import { useTranslation } from "react-i18next";

import { formatRelativeTime } from "../utils/relativeTime";
import {
  metricAutoRefreshIntervals,
  metricBucketDurations,
  type MetricAutoRefreshInterval,
  type MetricBucketMultiplier,
  type MetricTimeframe,
} from "./normalize";
import type { MetricsBucketDuration } from "../api";

import styles from "./MetricsControls.module.css";

export type MetricsControlsProps<Timeframe extends MetricTimeframe> = {
  autoRefresh: MetricAutoRefreshInterval;
  bucketDuration: MetricsBucketDuration;
  bucketDurations?: readonly MetricsBucketDuration[];
  bucketMultiplier?: MetricBucketMultiplier;
  bucketMultiplierPlaceholder?: number;
  disabled?: boolean;
  eventFilter?: MetricsFilterProps;
  lastUpdatedAt?: Date;
  loading?: boolean;
  onAutoRefreshChange: (value: MetricAutoRefreshInterval) => void;
  onBucketDurationChange: (value: MetricsBucketDuration) => void;
  onBucketMultiplierChange?: (value: MetricBucketMultiplier) => void;
  onRefresh?: () => void;
  onTimeframeChange: (value: Timeframe) => void;
  scopeFilter?: MetricsFilterProps;
  timeframe: Timeframe;
  timeframes: readonly Timeframe[];
};

export type MetricsFilterProps = {
  allLabel: string;
  label: string;
  onChange: (value: string | null) => void;
  options: ReadonlyArray<{
    label: string;
    value: string;
  }>;
  value: string | null;
};

export function MetricsControls<Timeframe extends MetricTimeframe>({
  autoRefresh,
  bucketDuration,
  bucketDurations = metricBucketDurations,
  bucketMultiplier,
  bucketMultiplierPlaceholder,
  disabled = false,
  eventFilter,
  lastUpdatedAt,
  loading = false,
  onAutoRefreshChange,
  onBucketDurationChange,
  onBucketMultiplierChange,
  onRefresh,
  onTimeframeChange,
  scopeFilter,
  timeframe,
  timeframes,
}: MetricsControlsProps<Timeframe>) {
  const { i18n, t } = useTranslation();
  const bucketMultiplierId = useId();
  const timeframeOptions = useMemo(
    () =>
      timeframes.map((value) => ({
        label: t(`metrics.timeframes.${value}`),
        value,
      })),
    [t, timeframes],
  );
  const bucketDurationOptions = useMemo(
    () =>
      bucketDurations.map((value) => ({
        label: t(`metrics.bucketDurations.${value}`),
        value,
      })),
    [bucketDurations, t],
  );
  const autoRefreshOptions = useMemo(
    () =>
      metricAutoRefreshIntervals.map((value) => ({
        label: t(`metrics.autoRefresh.${value}`),
        value,
      })),
    [t],
  );
  const scopeOptions = useMemo(
    () =>
      scopeFilter ? [{ label: scopeFilter.allLabel, value: "_all" }, ...scopeFilter.options] : [],
    [scopeFilter],
  );
  const eventOptions = useMemo(
    () =>
      eventFilter ? [{ label: eventFilter.allLabel, value: "_all" }, ...eventFilter.options] : [],
    [eventFilter],
  );
  const lastUpdated = lastUpdatedAt
    ? t("metrics.controls.lastUpdated", {
        time: formatRelativeTime(lastUpdatedAt.toISOString(), new Date(), i18n.language),
      })
    : t("metrics.controls.waiting");
  const effectiveBucketMultiplier =
    typeof bucketMultiplier === "number" ? bucketMultiplier : (bucketMultiplierPlaceholder ?? 1);
  const multiplierValue = typeof bucketMultiplier === "number" ? `${bucketMultiplier}` : "";

  return (
    <div className={styles["root"]}>
      <Select
        allowDeselect={false}
        data={timeframeOptions}
        disabled={disabled}
        label={t("metrics.controls.timeframe")}
        onChange={(value) => {
          if (value) {
            onTimeframeChange(value);
          }
        }}
        value={timeframe}
      />
      <Select
        allowDeselect={false}
        data={bucketDurationOptions}
        disabled={disabled}
        label={t("metrics.controls.bucketDuration")}
        onChange={(value) => {
          if (value) {
            onBucketDurationChange(value);
          }
        }}
        value={bucketDuration}
      />
      {onBucketMultiplierChange ? (
        <div className={styles["numberField"]}>
          <label htmlFor={bucketMultiplierId}>{t("metrics.controls.bucketMultiplier")}</label>
          <div className={styles["numberInputRow"]}>
            <button
              aria-label={t("metrics.controls.decreaseBucketMultiplier")}
              disabled={disabled || effectiveBucketMultiplier <= 1}
              onClick={() => onBucketMultiplierChange(Math.max(1, effectiveBucketMultiplier - 1))}
              type="button"
            >
              -
            </button>
            <input
              disabled={disabled}
              id={bucketMultiplierId}
              inputMode="numeric"
              min={1}
              onChange={(event) => {
                const value = event.currentTarget.value.trim();
                onBucketMultiplierChange(
                  /^\d+$/.test(value) ? Math.max(1, Number.parseInt(value, 10)) : "AUTO",
                );
              }}
              placeholder={`${bucketMultiplierPlaceholder ?? ""}`}
              step={1}
              type="number"
              value={multiplierValue}
            />
            <button
              aria-label={t("metrics.controls.increaseBucketMultiplier")}
              disabled={disabled}
              onClick={() => onBucketMultiplierChange(effectiveBucketMultiplier + 1)}
              type="button"
            >
              +
            </button>
          </div>
        </div>
      ) : null}
      {scopeFilter ? (
        <Select
          allowDeselect={false}
          data={scopeOptions}
          disabled={disabled}
          label={scopeFilter.label}
          onChange={(value) => scopeFilter.onChange(value === "_all" ? null : value)}
          value={scopeFilter.value ?? "_all"}
        />
      ) : null}
      {eventFilter ? (
        <Select
          allowDeselect={false}
          data={eventOptions}
          disabled={disabled}
          label={eventFilter.label}
          onChange={(value) => eventFilter.onChange(value === "_all" ? null : value)}
          value={eventFilter.value ?? "_all"}
        />
      ) : null}
      <SegmentedControl
        className={styles["autoRefresh"]}
        data={autoRefreshOptions}
        disabled={disabled}
        onChange={onAutoRefreshChange}
        value={autoRefresh}
      />
      <div className={styles["status"]}>
        <Text component="span" size="sm">
          {loading ? t("metrics.controls.loading") : lastUpdated}
        </Text>
      </div>
      {onRefresh ? (
        <Button
          className={styles["refresh"]}
          disabled={disabled || loading}
          onClick={onRefresh}
          type="button"
          variant="light"
        >
          {t("metrics.controls.refresh")}
        </Button>
      ) : null}
    </div>
  );
}
