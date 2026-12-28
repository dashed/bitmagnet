import type { ChangeEvent, KeyboardEvent } from "react";
import { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import { useTranslation } from "react-i18next";

import { type ContentLookup, type SeenTorrent, useChange, useQuestion } from "../api";
import { useToast } from "./toast";
import { useDebouncedValue } from "../utils/debounce";
import { useDialogFocus } from "../utils/dialogFocus";
import {
  TAG_SUGGEST_DEBOUNCE_MS,
  addTagName,
  canConfirmDelete,
  canSubmitTagMutation,
  getErrorMessage,
  getNextLookup,
  getNextSuggestionIndex,
  getSubmittedTags,
  normalizeTagName,
  removeTagName,
  type TagMutationKind,
} from "../utils/torrentMutationActions";
import styles from "./TorrentMutationActions.module.css";

export type TorrentActionItem = SeenTorrent & { magnetUri: string };

type TorrentMutationActionsProps = {
  className?: string;
  onDeleteSuccess?: () => void;
  /** None of them twice. */
  torrents: readonly SeenTorrent[];
};

type TorrentBulkActionsBarProps = {
  items: readonly TorrentActionItem[];
  onClearSelection: () => void;
};

export function TorrentBulkActionsBar({ items, onClearSelection }: TorrentBulkActionsBarProps) {
  const notify = useToast();
  const { t } = useTranslation();
  const infoHashes = useMemo(() => items.map((item) => item.infoHash), [items]);
  const magnetLinks = useMemo(() => items.map((item) => item.magnetUri).join("\n"), [items]);
  const infoHashLines = useMemo(() => infoHashes.join("\n"), [infoHashes]);

  async function copyToClipboard(value: string, successMessage: string, failureMessage: string) {
    try {
      await navigator.clipboard.writeText(value);
      notify({ message: successMessage });
    } catch {
      notify({ message: failureMessage, tone: "error" });
    }
  }

  return (
    <section className={styles["bulkBar"]} aria-label={t("actions.bulkLabel")}>
      <div className={styles["bulkHeader"]}>
        <p className={styles["bulkTitle"]}>
          {t("actions.selectedCount", { count: infoHashes.length })}
        </p>
        <button className={styles["secondaryButton"]} onClick={onClearSelection} type="button">
          {t("actions.clearSelection")}
        </button>
      </div>

      <div className={styles["bulkActions"]}>
        <details className={styles["actionPanel"]}>
          <summary>{t("actions.copy.title")}</summary>
          <div className={styles["panelBody"]}>
            <p className={styles["panelText"]}>{t("actions.copy.body")}</p>
            <div className={styles["buttonRow"]}>
              <button
                className={styles["secondaryButton"]}
                disabled={items.length === 0}
                onClick={() =>
                  void copyToClipboard(
                    magnetLinks,
                    t("actions.copy.magnetSuccess", { count: items.length }),
                    t("actions.copy.magnetError"),
                  )
                }
                type="button"
              >
                {t("actions.copy.magnetLinks")}
              </button>
              <button
                className={styles["secondaryButton"]}
                disabled={items.length === 0}
                onClick={() =>
                  void copyToClipboard(
                    infoHashLines,
                    t("actions.copy.infoHashSuccess", { count: items.length }),
                    t("actions.copy.infoHashError"),
                  )
                }
                type="button"
              >
                {t("actions.copy.infoHashes")}
              </button>
            </div>
          </div>
        </details>

        <TorrentMutationActions
          className={styles["bulkMutationPanels"]}
          onDeleteSuccess={onClearSelection}
          torrents={items}
        />
      </div>
    </section>
  );
}

export function TorrentMutationActions({
  className,
  onDeleteSuccess,
  torrents,
}: TorrentMutationActionsProps) {
  const infoHashes = useMemo(() => torrents.map(({ infoHash }) => infoHash), [torrents]);
  const classNames = className ? `${styles["actionPanels"]} ${className}` : styles["actionPanels"];

  return (
    <div className={classNames}>
      <TagActions infoHashes={infoHashes} />
      <ReprocessActions infoHashes={infoHashes} />
      <DeleteActions onDeleteSuccess={onDeleteSuccess} torrents={torrents} />
    </div>
  );
}

function TagActions({ infoHashes }: { infoHashes: readonly string[] }) {
  const [tagInput, setTagInput] = useState("");
  const [tagNames, setTagNames] = useState<string[]>([]);
  const [activeSuggestionIndex, setActiveSuggestionIndex] = useState(-1);
  const debouncedTagInput = useDebouncedValue(tagInput, TAG_SUGGEST_DEBOUNCE_MS);
  const prefix = normalizeTagName(debouncedTagInput);
  const listboxId = useId();
  const notify = useToast();
  const { i18n, t } = useTranslation();
  const locale = i18n.resolvedLanguage ?? i18n.language;

  const {
    answer: suggested,
    error: suggestionError,
    isError: isSuggestionError,
  } = useQuestion("suggestTags", { exclude: tagNames, prefix }, { enabled: prefix.length > 0 });

  const suggestions = useMemo(() => {
    if (!prefix) {
      return [];
    }

    const tagNameSet = new Set(tagNames);

    return suggested?.filter((suggestion) => !tagNameSet.has(suggestion.name)) ?? [];
  }, [prefix, suggested, tagNames]);

  const changeTags = useChange("changeTags", {
    onError: (error) => {
      notify({
        message: t("actions.tags.error", { error: getErrorMessage(error) }),
        tone: "error",
      });
    },
    onDone: ({ change, infoHashes: changed, tags }) => {
      notify({
        message: t(`actions.tags.${change}Success`, {
          count: changed.length,
          tagCount: tags.length,
        }),
      });
    },
    onUnclear: (outcome) => {
      notify({ message: t(`changes.${outcome}`), tone: "error" });
    },
  });

  useEffect(() => {
    if (!isSuggestionError) {
      return;
    }

    notify({
      message: t("actions.tags.suggestionError", {
        error: getErrorMessage(suggestionError),
      }),
      tone: "error",
    });
  }, [isSuggestionError, notify, suggestionError, t]);

  useEffect(() => {
    setActiveSuggestionIndex((currentIndex) =>
      currentIndex >= suggestions.length ? -1 : currentIndex,
    );
  }, [suggestions.length]);

  function addTag(tagName: string) {
    const nextTags = addTagName(tagNames, tagName);
    setTagNames(nextTags);
    setTagInput("");
    setActiveSuggestionIndex(-1);
  }

  function submitTagMutation(kind: TagMutationKind) {
    if (!canSubmitTagMutation(kind, infoHashes.length, tagNames, tagInput, changeTags.isPending)) {
      return;
    }

    const nextTagNames = getSubmittedTags(tagNames, tagInput);
    setTagNames(nextTagNames);
    setTagInput("");
    setActiveSuggestionIndex(-1);
    changeTags.send({ change: kind, infoHashes: [...infoHashes], tags: nextTagNames });
  }

  function handleTagKeyDown(event: KeyboardEvent<HTMLInputElement>) {
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setActiveSuggestionIndex((currentIndex) =>
        getNextSuggestionIndex(currentIndex, suggestions.length, "down"),
      );
      return;
    }

    if (event.key === "ArrowUp") {
      event.preventDefault();
      setActiveSuggestionIndex((currentIndex) =>
        getNextSuggestionIndex(currentIndex, suggestions.length, "up"),
      );
      return;
    }

    if (event.key === "Enter") {
      event.preventDefault();
      const activeSuggestion = suggestions[activeSuggestionIndex];
      addTag(activeSuggestion?.name ?? tagInput);
      return;
    }

    if (event.key === ",") {
      event.preventDefault();
      addTag(tagInput);
    }
  }

  const inputDisabled = changeTags.isPending;
  const suggestionsOpen = suggestions.length > 0;
  const activeSuggestionId =
    activeSuggestionIndex >= 0 ? `${listboxId}-${activeSuggestionIndex}` : undefined;

  return (
    <details className={styles["actionPanel"]}>
      <summary>{t("actions.tags.title")}</summary>
      <div className={styles["panelBody"]}>
        <label className={styles["tagField"]}>
          <span>{t("actions.tags.inputLabel")}</span>
          <div className={styles["tagInputWrap"]}>
            {tagNames.length > 0 ? (
              <ul className={styles["chipList"]}>
                {tagNames.map((tagName) => (
                  <li className={styles["chip"]} key={tagName}>
                    <span>{tagName}</span>
                    <button
                      aria-label={t("actions.tags.removeChip", { tagName })}
                      disabled={inputDisabled}
                      onClick={() => setTagNames(removeTagName(tagNames, tagName))}
                      type="button"
                    >
                      x
                    </button>
                  </li>
                ))}
              </ul>
            ) : null}
            <input
              aria-activedescendant={activeSuggestionId}
              aria-autocomplete="list"
              aria-controls={suggestionsOpen ? listboxId : undefined}
              aria-expanded={suggestionsOpen}
              aria-haspopup="listbox"
              autoComplete="off"
              className={styles["tagInput"]}
              disabled={inputDisabled}
              onChange={(event: ChangeEvent<HTMLInputElement>) => setTagInput(event.target.value)}
              onKeyDown={handleTagKeyDown}
              placeholder={t("actions.tags.placeholder")}
              role="combobox"
              type="text"
              value={tagInput}
            />
          </div>
          {suggestionsOpen ? (
            <div
              aria-label={t("actions.tags.suggestionsLabel")}
              className={styles["suggestions"]}
              id={listboxId}
              role="listbox"
            >
              {suggestions.map((suggestion, index) => (
                <button
                  aria-selected={index === activeSuggestionIndex}
                  className={styles["suggestion"]}
                  id={`${listboxId}-${index}`}
                  key={suggestion.name}
                  onClick={() => addTag(suggestion.name)}
                  onMouseDown={(event) => event.preventDefault()}
                  role="option"
                  type="button"
                >
                  <span>{suggestion.name}</span>
                  <small>{suggestion.count.toLocaleString(locale)}</small>
                </button>
              ))}
            </div>
          ) : null}
        </label>

        <div className={styles["buttonRow"]}>
          <button
            className={styles["secondaryButton"]}
            disabled={
              !canSubmitTagMutation(
                "put",
                infoHashes.length,
                tagNames,
                tagInput,
                changeTags.isPending,
              )
            }
            onClick={() => submitTagMutation("put")}
            type="button"
          >
            {t("actions.tags.put")}
          </button>
          <button
            className={styles["secondaryButton"]}
            disabled={
              !canSubmitTagMutation(
                "set",
                infoHashes.length,
                tagNames,
                tagInput,
                changeTags.isPending,
              )
            }
            onClick={() => submitTagMutation("set")}
            type="button"
          >
            {t("actions.tags.set")}
          </button>
          <button
            className={styles["secondaryButton"]}
            disabled={
              !canSubmitTagMutation(
                "delete",
                infoHashes.length,
                tagNames,
                tagInput,
                changeTags.isPending,
              )
            }
            onClick={() => submitTagMutation("delete")}
            type="button"
          >
            {t("actions.tags.delete")}
          </button>
        </div>
      </div>
    </details>
  );
}

function ReprocessActions({ infoHashes }: { infoHashes: readonly string[] }) {
  const [lookup, setLookup] = useState<ContentLookup>("none");
  const [rematch, setRematch] = useState(false);
  const notify = useToast();
  const { t } = useTranslation();

  const reprocess = useChange("reprocessTorrents", {
    onError: (error) => {
      notify({
        message: t("actions.reprocess.error", { error: getErrorMessage(error) }),
        tone: "error",
      });
    },
    onDone: ({ infoHashes: queued }) => {
      notify({ message: t("actions.reprocess.success", { count: queued.length }) });
    },
    onUnclear: (outcome) => {
      notify({ message: t(`changes.${outcome}`), tone: "error" });
    },
  });

  function submitReprocess() {
    if (infoHashes.length === 0 || reprocess.isPending) {
      return;
    }

    reprocess.send({ infoHashes: [...infoHashes], lookup, rematch });
  }

  return (
    <details className={styles["actionPanel"]}>
      <summary>{t("actions.reprocess.title")}</summary>
      <div className={styles["panelBody"]}>
        <fieldset className={styles["checkboxList"]} disabled={reprocess.isPending}>
          <legend className={styles["checkboxLegend"]}>{t("actions.reprocess.options")}</legend>
          <label className={styles["checkboxRow"]}>
            <input
              checked={lookup !== "none"}
              onChange={(event) => setLookup(getNextLookup(lookup, "local", event.target.checked))}
              type="checkbox"
            />
            <span>{t("actions.reprocess.localSearch")}</span>
          </label>
          <label className={styles["checkboxRow"]}>
            <input
              checked={lookup === "apis"}
              onChange={(event) => setLookup(getNextLookup(lookup, "apis", event.target.checked))}
              type="checkbox"
            />
            <span>{t("actions.reprocess.externalApiSearch")}</span>
          </label>
          <label className={styles["checkboxRow"]}>
            <input
              checked={rematch}
              onChange={(event) => setRematch(event.target.checked)}
              type="checkbox"
            />
            <span>{t("actions.reprocess.forceRematch")}</span>
          </label>
        </fieldset>
        <div className={styles["buttonRow"]}>
          <button
            className={styles["secondaryButton"]}
            disabled={infoHashes.length === 0 || reprocess.isPending}
            onClick={submitReprocess}
            type="button"
          >
            {t("actions.reprocess.submit")}
          </button>
        </div>
      </div>
    </details>
  );
}

// Rearranging the rows preserves a selection. A new creation time means a different torrent.
function deletionTarget(torrents: readonly SeenTorrent[]) {
  return torrents
    .map(({ infoHash, createdAt }) => JSON.stringify([infoHash, createdAt]))
    .sort()
    .join("\n");
}

function DeleteActions({
  onDeleteSuccess,
  torrents,
}: Pick<TorrentMutationActionsProps, "onDeleteSuccess" | "torrents">) {
  const [dialogOpen, setDialogOpen] = useState(false);
  const target = useMemo(
    () => (dialogOpen ? deletionTarget(torrents) : null),
    [dialogOpen, torrents],
  );
  const [agreed, setAgreed] = useState<string | null>(null);
  const acknowledged = agreed !== null && agreed === target;
  // Even a later return to these rows requires a fresh confirmation.
  if (agreed !== null && !acknowledged) setAgreed(null);

  const checkbox = useRef<HTMLInputElement>(null);
  // An answer may belong to a selection the page no longer shows.
  const visibleTarget = useRef<string | null>(null);
  useLayoutEffect(() => {
    visibleTarget.current = target;
    return () => {
      visibleTarget.current = null;
    };
  }, [target]);
  const notify = useToast();
  const { t } = useTranslation();

  const deletion = useChange("deleteTorrents", {
    onError: (error) => {
      notify({
        message: t("actions.delete.error", { error: getErrorMessage(error) }),
        tone: "error",
      });
    },
    onDone: ({ torrents: deleted }) => {
      setDialogOpen(false);
      if (visibleTarget.current !== deletionTarget(deleted)) {
        notify({ message: t("actions.delete.previous") });
        return;
      }
      notify({ message: t("actions.delete.success", { count: deleted.length }) });
      onDeleteSuccess?.();
    },
    onUnclear: (outcome) => {
      setDialogOpen(false);
      notify({ message: t(`changes.${outcome}`), tone: "error" });
    },
  });

  function closeDialog() {
    if (deletion.isPending) {
      return;
    }

    setDialogOpen(false);
  }

  function openDialog() {
    if (torrents.length === 0 || deletion.isPending) {
      return;
    }

    setDialogOpen(true);
  }

  function confirmDelete() {
    if (!canConfirmDelete(torrents.length, acknowledged, deletion.isPending)) {
      return;
    }

    deletion.send({
      torrents: torrents.map(({ createdAt, infoHash }) => ({ createdAt, infoHash })),
    });
  }

  const dialogRef = useDialogFocus(dialogOpen, closeDialog);
  useEffect(() => {
    if (target !== null && !acknowledged && !deletion.isPending) checkbox.current?.focus();
  }, [target, acknowledged, deletion.isPending]);

  return (
    <details className={styles["actionPanel"]}>
      <summary>{t("actions.delete.title")}</summary>
      <div className={styles["panelBody"]}>
        <p className={styles["warningText"]}>{t("actions.delete.warning")}</p>
        <div className={styles["buttonRow"]}>
          <button
            className={styles["dangerButton"]}
            disabled={torrents.length === 0 || deletion.isPending}
            onClick={openDialog}
            type="button"
          >
            {t("actions.delete.open")}
          </button>
        </div>
      </div>

      {dialogOpen ? (
        <div
          className={styles["dialogBackdrop"]}
          onClick={(event) => {
            if (event.target === event.currentTarget) {
              closeDialog();
            }
          }}
          role="presentation"
        >
          <div
            aria-labelledby="torrent-delete-dialog-title"
            aria-modal="true"
            className={styles["dialog"]}
            ref={dialogRef}
            role="dialog"
            tabIndex={-1}
          >
            <h3 id="torrent-delete-dialog-title">
              {t("actions.delete.dialogTitle", { count: torrents.length })}
            </h3>
            <p className={styles["panelText"]}>
              {t("actions.delete.dialogBody", { count: torrents.length })}
            </p>
            <p className={styles["warningText"]}>{t("actions.delete.warning")}</p>
            <label className={styles["checkboxRow"]}>
              <input
                ref={checkbox}
                checked={acknowledged}
                disabled={deletion.isPending}
                onChange={(event) => setAgreed(event.target.checked ? target : null)}
                type="checkbox"
              />
              <span>{t("actions.delete.acknowledge")}</span>
            </label>
            <div className={styles["dialogActions"]}>
              <button
                className={styles["secondaryButton"]}
                disabled={deletion.isPending}
                onClick={closeDialog}
                type="button"
              >
                {t("actions.delete.cancel")}
              </button>
              <button
                className={styles["dangerButton"]}
                disabled={!canConfirmDelete(torrents.length, acknowledged, deletion.isPending)}
                onClick={confirmDelete}
                type="button"
              >
                {t("actions.delete.confirm")}
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </details>
  );
}
