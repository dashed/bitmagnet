import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";

import { type JobFilters, type JobStatus, useChange } from "../../api";
import { useToast } from "../../components/toast";
import { getErrorMessage } from "./format";
import { QUEUE_NAMES, QUEUE_STATUSES, sortQueues, sortStatuses } from "./constants";
import { QueuePurgeDialog } from "./QueuePurgeDialog";
import { QueueReprocessBatchDialog } from "./QueueReprocessBatchDialog";
import styles from "../QueuePage.module.css";

function ScopeChips<TValue extends string>({
  allLabel,
  legend,
  onClear,
  onToggle,
  options,
  selected,
}: {
  allLabel: string;
  legend: string;
  onClear: () => void;
  onToggle: (value: TValue) => void;
  options: ReadonlyArray<{ label: string; value: TValue }>;
  selected: readonly TValue[];
}) {
  const selectedSet = new Set(selected);

  return (
    <div className={styles["facetGroup"]}>
      <span>{legend}</span>
      <div className={styles["chipRow"]}>
        <button
          className={styles["chip"]}
          data-active={selected.length === 0}
          onClick={onClear}
          type="button"
        >
          <span>{allLabel}</span>
        </button>
        {options.map((option) => (
          <button
            className={styles["chip"]}
            data-active={selectedSet.has(option.value)}
            key={option.value}
            onClick={() => onToggle(option.value)}
            type="button"
          >
            <span>{option.label}</span>
          </button>
        ))}
      </div>
    </div>
  );
}

function toggleQueueScope(current: readonly string[], value: string) {
  return current.includes(value)
    ? current.filter((item) => item !== value)
    : sortQueues([...current, value]);
}

function toggleStatusScope(current: readonly JobStatus[], value: JobStatus) {
  return current.includes(value)
    ? current.filter((item) => item !== value)
    : sortStatuses([...current, value]);
}

export function QueueAdminSection() {
  const { t } = useTranslation();
  const notify = useToast();
  const [selectedQueues, setSelectedQueues] = useState<string[]>([]);
  const [selectedStatuses, setSelectedStatuses] = useState<JobStatus[]>([]);
  const [purgeDialogOpen, setPurgeDialogOpen] = useState(false);
  const [reprocessDialogOpen, setReprocessDialogOpen] = useState(false);
  const filters = useMemo<JobFilters>(
    () => ({
      queues: selectedQueues,
      statuses: selectedStatuses,
    }),
    [selectedQueues, selectedStatuses],
  );
  const queueOptions = useMemo(
    () =>
      QUEUE_NAMES.map((queue) => ({
        label: queue,
        value: queue,
      })),
    [],
  );
  const statusOptions = useMemo(
    () =>
      QUEUE_STATUSES.map((status) => ({
        label: t(`queue.status.${status}`),
        value: status,
      })),
    [t],
  );
  const purge = useChange("purgeJobs", {
    onError: (error) => {
      notify({
        message: t("queue.admin.purgeError", {
          error: getErrorMessage(error),
        }),
        tone: "error",
      });
    },
    onDone: () => {
      setPurgeDialogOpen(false);
      notify({
        message: t("queue.admin.purgeSuccess"),
      });
    },
    onUnclear: (outcome) => {
      setPurgeDialogOpen(false);
      notify({ message: t(`changes.${outcome}`), tone: "error" });
    },
  });
  const reprocess = useChange("reprocessMany", {
    onError: (error) => {
      notify({
        message: t("queue.admin.reprocessError", {
          error: getErrorMessage(error),
        }),
        tone: "error",
      });
    },
    onDone: () => {
      setReprocessDialogOpen(false);
      notify({
        message: t("queue.admin.reprocessSuccess"),
      });
    },
    onUnclear: (outcome) => {
      setReprocessDialogOpen(false);
      notify({ message: t(`changes.${outcome}`), tone: "error" });
    },
  });

  function openPurgeDialog() {
    purge.reset();
    setPurgeDialogOpen(true);
  }

  function closePurgeDialog() {
    if (purge.isPending) {
      return;
    }

    purge.reset();
    setPurgeDialogOpen(false);
  }

  function openReprocessDialog() {
    reprocess.reset();
    setReprocessDialogOpen(true);
  }

  function closeReprocessDialog() {
    if (reprocess.isPending) {
      return;
    }

    reprocess.reset();
    setReprocessDialogOpen(false);
  }

  return (
    <section className={styles["section"]} id="queue-admin">
      <div className={styles["sectionHeader"]}>
        <div>
          <h2>{t("queue.admin.title")}</h2>
          <p>{t("queue.admin.body")}</p>
        </div>
      </div>

      <div className={styles["adminPanel"]}>
        <ScopeChips
          allLabel={t("queue.facets.allQueues")}
          legend={t("queue.admin.queueScope")}
          onClear={() => setSelectedQueues([])}
          onToggle={(queue) => setSelectedQueues((current) => toggleQueueScope(current, queue))}
          options={queueOptions}
          selected={selectedQueues}
        />
        <ScopeChips
          allLabel={t("queue.facets.allStatuses")}
          legend={t("queue.admin.statusScope")}
          onClear={() => setSelectedStatuses([])}
          onToggle={(status) =>
            setSelectedStatuses((current) => toggleStatusScope(current, status))
          }
          options={statusOptions}
          selected={selectedStatuses}
        />
        <div className={styles["adminActions"]}>
          <p className={styles["warningText"]}>{t("queue.admin.warning")}</p>
          <button
            className={styles["secondaryButton"]}
            disabled={reprocess.isPending}
            onClick={openReprocessDialog}
            type="button"
          >
            {t("queue.admin.openReprocess")}
          </button>
          <button
            className={styles["dangerButton"]}
            disabled={purge.isPending}
            onClick={openPurgeDialog}
            type="button"
          >
            {t("queue.admin.openPurge")}
          </button>
        </div>
      </div>

      <QueuePurgeDialog
        error={purge.error}
        filters={filters}
        isPending={purge.isPending}
        onClose={closePurgeDialog}
        onConfirm={() => purge.send(filters)}
        open={purgeDialogOpen}
      />
      <QueueReprocessBatchDialog
        error={reprocess.error}
        isPending={reprocess.isPending}
        onClose={closeReprocessDialog}
        onConfirm={reprocess.send}
        open={reprocessDialogOpen}
      />
    </section>
  );
}
