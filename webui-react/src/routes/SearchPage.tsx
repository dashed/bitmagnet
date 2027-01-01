import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import type { TFunction } from "i18next";
import {
  type ChangeEvent,
  type FormEvent,
  type InputHTMLAttributes,
  lazy,
  type ReactNode,
  Suspense,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useTranslation } from "react-i18next";

import {
  type FacetCount,
  type SearchBackend,
  type TorrentItem,
  type TorrentPage,
  useQuestion,
} from "../api";
import { ListSkeleton } from "../components/ListSkeleton";
import { QueryError } from "../components/QueryError";
import { type TorrentActionItem } from "../components/TorrentMutationActions";
import { useToast } from "../components/toast";
import { isSearchModesEnabled } from "../flags";
import {
  addSavedSearch,
  deleteSavedSearch,
  renameSavedSearch,
  type SavedSearch,
  useSavedSearches,
} from "../searches/savedSearches";
import {
  clearRecentSearches,
  recordRecentSearch,
  useRecentSearches,
} from "../searches/recentSearches";
import { useDialogFocus } from "../utils/dialogFocus";
import { formatFileSize } from "../utils/filesize";
import { highlightMatches } from "../utils/highlightMatches";
import { formatIntEstimate } from "../utils/intEstimate";
import { formatRelativeTime } from "../utils/relativeTime";
import {
  DEFAULT_SIZE_UNIT,
  ORDER_OPTIONS,
  PAGE_SIZE_OPTIONS,
  PUBLISHED_PRESETS,
  SEARCH_MODES,
  SIZE_UNITS,
  TORRENT_SEARCH_FACET_KEYS,
  type ContentTypeSelection,
  formatPublishedRangeValue,
  getDefaultDescending,
  getPublishedRangeInputValues,
  getTorrentSearch,
  isPublishedPreset,
  isTorrentSearchFacetRelevant,
  parseTorrentSearchParams,
  sanitizeFacetSelections,
  type SearchMode,
  type SizeUnit,
  sizeToBytes,
  stringifyTorrentSearchParams,
  type TorrentSearchFacetKey,
  type TorrentSearchFacetSelections,
  type TorrentSearchState,
  type TorrentSearchUrlParams,
  updateQuery,
  updateSearchMode,
} from "./searchParams";
import {
  createSearchPagingState,
  evaluateSearchPage,
  getPartialPageStatus,
  MAX_PARTIAL_PAGE_RETRIES,
  resetPagingStateForScope,
  type SearchPagingState,
} from "./searchPagination";
import {
  clearSelectionOnSearchParamsChange,
  getPageSelectionState,
  toggleInfoHashSelection,
  togglePageSelection,
} from "./searchSelection";
import { simplifyQuery } from "./simplifyQuery";
import styles from "./SearchPage.module.css";

const LazyTorrentBulkActionsBar = lazy(async () => {
  const module = await import("../components/TorrentMutationActions");

  return { default: module.TorrentBulkActionsBar };
});
const LazyFileSearchView = lazy(() => import("./searchModes/FileSearchView"));
const LazyPathBrowseView = lazy(() => import("./searchModes/PathBrowseView"));
const BINARY_FILE_SIZE_UNIT_PATTERN = / ([KMGTPE])B$/;
const EMPTY_FACET_FILTERS: Record<TorrentSearchFacetKey, string> = {
  file_type: "",
  genre: "",
  language: "",
  torrent_source: "",
  torrent_tag: "",
  video_resolution: "",
  video_source: "",
};
const PUBLISHED_CUSTOM_RANGE_VALUE = "__custom_range";
const TRAILING_ZERO_FILE_SIZE_PATTERN = /\.0 (?=[KMGTPE]B$)/;

const EMPTY_SEARCH_ITEMS: TorrentItem[] = [];
type SizeDraft = {
  max: string;
  maxUnit: SizeUnit;
  min: string;
  minUnit: SizeUnit;
};
type PublishedRangeDraft = {
  end: string;
  start: string;
};
type SearchSelectionState = {
  infoHashes: Set<string>;
  searchParamsKey: string;
};
type ActiveFilter =
  | {
      facetKey: TorrentSearchFacetKey;
      id: string;
      kind: "facet";
      label: string;
      value: string;
    }
  | {
      id: string;
      kind: "contentType" | "published" | "size";
      label: string;
    };
type ContentTypeOption = {
  count: number;
  isEstimate: boolean;
  label: string;
  value: ContentTypeSelection;
};
type DynamicFacetOption = {
  count: number;
  isEstimate: boolean;
  label: string;
  value: string;
};
type SavedSearchControlsProps = {
  params: TorrentSearchUrlParams;
  suggestedName: string;
};

function IndeterminateCheckbox({
  indeterminate,
  ...props
}: InputHTMLAttributes<HTMLInputElement> & { indeterminate: boolean }) {
  const checkboxRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (checkboxRef.current) {
      checkboxRef.current.indeterminate = indeterminate;
    }
  }, [indeterminate]);

  return <input {...props} ref={checkboxRef} type="checkbox" />;
}

function getPeerCount(value: number | null | undefined) {
  return value ?? 0;
}

function getResultTitle(item: TorrentItem) {
  return item.title.trim() || item.torrent.name;
}

function getPeerLabel(item: TorrentItem, locale: string) {
  return `${getPeerCount(item.seeders).toLocaleString(locale)} / ${getPeerCount(
    item.leechers,
  ).toLocaleString(locale)}`;
}

function getSizeDraft(search: TorrentSearchState): SizeDraft {
  return {
    max: search.maxSize?.toString() ?? "",
    maxUnit: search.maxSizeUnit,
    min: search.minSize?.toString() ?? "",
    minUnit: search.minSizeUnit,
  };
}

function parseSizeInput(value: string) {
  const trimmed = value.trim();

  if (!trimmed) {
    return undefined;
  }

  const parsed = Number.parseInt(trimmed, 10);

  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

function getPublishedRangeDraft(value: string | undefined): PublishedRangeDraft {
  return getPublishedRangeInputValues(value) ?? { end: "", start: "" };
}

function isPublishedRangeDraftComplete(draft: PublishedRangeDraft) {
  return Boolean(draft.start && draft.end);
}

function isPublishedRangeDraftInvalid(draft: PublishedRangeDraft) {
  return isPublishedRangeDraftComplete(draft) && !formatPublishedRangeValue(draft.start, draft.end);
}

function getDhtSeenTooltip(
  item: TorrentItem,
  labels: { count: string; first: string; last: string },
) {
  if (!item.dhtLastSeenAt) {
    return "";
  }

  const fmt = (iso: string) => new Date(iso).toLocaleString();

  return [
    item.dhtFirstSeenAt ? `${labels.first}: ${fmt(item.dhtFirstSeenAt)}` : undefined,
    `${labels.last}: ${fmt(item.dhtLastSeenAt)}`,
    `${labels.count}: ${item.dhtSeenCount.toLocaleString()}`,
  ]
    .filter(Boolean)
    .join("\n");
}

function getContentTypeLabel(value: ContentTypeSelection | null, t: (key: string) => string) {
  return value && value !== "null" ? t(`contentTypes.${value}`) : t("contentTypes.unknown");
}

// A single-file torrent has no separate file rows, so the crawler leaves
// filesCount null; it nonetheless has exactly one file. Surface that as 1 so the
// result row shows a file count instead of hiding it (mirrors the detail page,
// which renders a single synthesised file row for single-file torrents).
function getDisplayFilesCount(torrent: TorrentItem["torrent"]): number | null {
  if (torrent.filesCount != null) {
    return torrent.filesCount;
  }

  return torrent.singleFile ? 1 : null;
}

function renderResultExtensions(extensions: string[], t: TFunction) {
  if (extensions.length === 0) {
    return null;
  }

  // Show every extension (user decision 2026-07-11: no "+N more" overflow);
  // the list wraps via the extensionList styles.
  const sorted = [...extensions].sort((a, b) => a.localeCompare(b));

  return (
    <ul aria-label={t("search.fileExtensions")} className={styles["extensionList"]}>
      {sorted.map((ext) => (
        <li className={styles["extensionChip"]} key={ext}>
          {ext}
        </li>
      ))}
    </ul>
  );
}

function getSelectedFacetKeys(selections: TorrentSearchFacetSelections) {
  return TORRENT_SEARCH_FACET_KEYS.filter((key) => (selections[key]?.length ?? 0) > 0);
}

function areFacetKeySetsEqual(
  left: ReadonlySet<TorrentSearchFacetKey>,
  right: ReadonlySet<TorrentSearchFacetKey>,
) {
  if (left.size !== right.size) {
    return false;
  }

  for (const key of left) {
    if (!right.has(key)) {
      return false;
    }
  }

  return true;
}

function getFacetValueLabel(key: TorrentSearchFacetKey, value: string, t: (key: string) => string) {
  if (value === "null" && (key === "video_resolution" || key === "video_source")) {
    return t("facets.unknown");
  }

  if (key === "file_type") {
    return t(`fileTypes.${value}`);
  }

  if (key === "video_resolution" && value.startsWith("V")) {
    return value.slice(1);
  }

  return value;
}

function formatFilterFileSize(bytes: number) {
  return formatFileSize(bytes)
    .replace(TRAILING_ZERO_FILE_SIZE_PATTERN, " ")
    .replace(BINARY_FILE_SIZE_UNIT_PATTERN, " $1iB");
}

function getSizeFilterLabel(search: TorrentSearchState, t: TFunction) {
  const maxBytes = sizeToBytes(search.maxSize, search.maxSizeUnit);
  const minBytes = sizeToBytes(search.minSize, search.minSizeUnit);
  const maxSize = maxBytes ? formatFilterFileSize(maxBytes) : undefined;
  const minSize = minBytes ? formatFilterFileSize(minBytes) : undefined;

  if (maxSize && minSize) {
    return t("search.sizeRange", { max: maxSize, min: minSize });
  }

  if (minSize) {
    return t("search.sizeAtLeast", { size: minSize });
  }

  if (maxSize) {
    return t("search.sizeAtMost", { size: maxSize });
  }

  return "";
}

function getActiveFilters(
  search: TorrentSearchState,
  selectedFacetKeys: readonly TorrentSearchFacetKey[],
  selections: TorrentSearchFacetSelections,
  t: TFunction,
): ActiveFilter[] {
  const filters: ActiveFilter[] = [];

  if (search.contentType) {
    filters.push({
      id: `content-type:${search.contentType}`,
      kind: "contentType",
      label: getContentTypeLabel(search.contentType, t),
    });
  }

  const sizeLabel = getSizeFilterLabel(search, t);

  if (sizeLabel) {
    filters.push({
      id: "size",
      kind: "size",
      label: sizeLabel,
    });
  }

  if (search.publishedAt) {
    const preset = isPublishedPreset(search.publishedAt)
      ? PUBLISHED_PRESETS.find((item) => item.value === search.publishedAt)
      : undefined;

    filters.push({
      id: `published:${search.publishedAt}`,
      kind: "published",
      label: preset ? t(preset.labelKey) : search.publishedAt,
    });
  }

  for (const key of selectedFacetKeys) {
    const facetLabel = t(`facets.${key}`);

    for (const value of selections[key] ?? []) {
      filters.push({
        facetKey: key,
        id: `facet:${key}:${value}`,
        kind: "facet",
        label: `${facetLabel}: ${getFacetValueLabel(key, value, t)}`,
        value,
      });
    }
  }

  return filters;
}

function getFacetAggLabel(key: TorrentSearchFacetKey, agg: FacetCount, t: (key: string) => string) {
  if (agg.value === null && (key === "video_resolution" || key === "video_source")) {
    return t("facets.unknown");
  }

  if (key === "file_type") {
    return t(`fileTypes.${agg.value}`);
  }

  if (key === "torrent_tag") {
    return String(agg.value);
  }

  return agg.label;
}

function getDynamicFacetOptions(
  facets: TorrentPage["facets"] | undefined,
  key: TorrentSearchFacetKey,
  selectedValues: readonly string[],
  t: (key: string) => string,
) {
  const options = new Map<string, DynamicFacetOption>();

  for (const agg of facets?.[key] ?? []) {
    const value = agg.value ?? "null";
    options.set(value, {
      count: agg.count,
      isEstimate: agg.isEstimate,
      label: getFacetAggLabel(key, agg, t),
      value,
    });
  }

  for (const value of selectedValues) {
    if (!options.has(value)) {
      options.set(value, {
        count: 0,
        isEstimate: false,
        label: getFacetValueLabel(key, value, t),
        value,
      });
    }
  }

  return Array.from(options.values());
}

function updateFacetSelection(
  selections: TorrentSearchFacetSelections,
  key: TorrentSearchFacetKey,
  value: string,
  checked: boolean,
) {
  const next: TorrentSearchFacetSelections = { ...selections };
  const currentValues = selections[key] ?? [];
  const nextValues = checked
    ? Array.from(new Set([...currentValues, value])).sort()
    : currentValues.filter((currentValue) => currentValue !== value);

  if (nextValues.length) {
    next[key] = nextValues;
  } else {
    delete next[key];
  }

  return next;
}

function getContentTypeOptions(
  aggregations: FacetCount[],
  selected: ContentTypeSelection | undefined,
  t: (key: string) => string,
): ContentTypeOption[] {
  const options = aggregations
    .map((agg) => {
      const value = (agg.value ?? "null") as ContentTypeSelection;

      return {
        count: agg.count,
        isEstimate: agg.isEstimate,
        label: getContentTypeLabel(value, t),
        value,
      };
    })
    .sort((left, right) => left.label.localeCompare(right.label));

  if (selected && !options.some((option) => option.value === selected)) {
    options.push({
      count: 0,
      isEstimate: false,
      label: getContentTypeLabel(selected, t),
      value: selected,
    });
  }

  return options;
}

function SavedSearchControls({ params, suggestedName }: SavedSearchControlsProps) {
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameName, setRenameName] = useState("");
  const [saveDialogOpen, setSaveDialogOpen] = useState(false);
  const [saveName, setSaveName] = useState("");
  const menuRef = useRef<HTMLDetailsElement>(null);
  const navigate = useNavigate({ from: "/" });
  const notify = useToast();
  const savedSearches = useSavedSearches();
  const { t } = useTranslation();

  function closeSaveDialog() {
    setSaveDialogOpen(false);
  }

  function openSaveDialog() {
    setSaveName(suggestedName);
    setSaveDialogOpen(true);
  }

  function handleSave(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    const savedSearch = addSavedSearch(saveName, params);

    if (!savedSearch) {
      return;
    }

    closeSaveDialog();
    notify({ message: t("savedSearches.saved") });
  }

  function handleApply(item: SavedSearch) {
    menuRef.current?.removeAttribute("open");
    void navigate({
      search: item.params,
      to: "/",
    });
  }

  function beginRename(item: SavedSearch) {
    setRenameName(item.name);
    setRenamingId(item.id);
  }

  function cancelRename() {
    setRenameName("");
    setRenamingId(null);
  }

  function handleRename(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();

    if (!renamingId || !renameSavedSearch(renamingId, renameName)) {
      return;
    }

    cancelRename();
  }

  function handleDelete(id: string) {
    deleteSavedSearch(id);

    if (renamingId === id) {
      cancelRename();
    }
  }

  const saveDialogRef = useDialogFocus(saveDialogOpen, closeSaveDialog);

  return (
    <div className={styles["savedSearchToolbar"]}>
      <button className={styles["submitSmall"]} onClick={openSaveDialog} type="button">
        {t("savedSearches.save")}
      </button>
      <details className={styles["savedSearchMenu"]} ref={menuRef}>
        <summary aria-label={t("savedSearches.title")}>
          <span>{t("savedSearches.title")}</span>
          {savedSearches.length > 0 ? (
            <span className={styles["savedSearchCount"]}>{savedSearches.length}</span>
          ) : null}
        </summary>
        <div className={styles["savedSearchMenuBody"]}>
          {savedSearches.length > 0 ? (
            <ul className={styles["savedSearchList"]}>
              {savedSearches.map((item) => (
                <li className={styles["savedSearchRow"]} key={item.id}>
                  {renamingId === item.id ? (
                    <form className={styles["savedSearchRenameForm"]} onSubmit={handleRename}>
                      <input
                        aria-label={t("savedSearches.renameNamed", { name: item.name })}
                        autoComplete="off"
                        autoFocus
                        className={styles["savedSearchRenameInput"]}
                        onChange={(event) => setRenameName(event.target.value)}
                        type="text"
                        value={renameName}
                      />
                      <div className={styles["savedSearchRenameActions"]}>
                        <button
                          className={styles["savedSearchAction"]}
                          disabled={!renameName.trim()}
                          type="submit"
                        >
                          {t("savedSearches.confirm")}
                        </button>
                        <button
                          className={styles["savedSearchAction"]}
                          onClick={cancelRename}
                          type="button"
                        >
                          {t("savedSearches.cancel")}
                        </button>
                      </div>
                    </form>
                  ) : (
                    <>
                      <button
                        className={styles["savedSearchApply"]}
                        onClick={() => handleApply(item)}
                        title={t("savedSearches.apply")}
                        type="button"
                      >
                        {item.name}
                      </button>
                      <button
                        aria-label={t("savedSearches.renameNamed", { name: item.name })}
                        className={styles["savedSearchAction"]}
                        onClick={() => beginRename(item)}
                        type="button"
                      >
                        {t("savedSearches.rename")}
                      </button>
                      <button
                        aria-label={t("savedSearches.deleteNamed", { name: item.name })}
                        className={`${styles["savedSearchAction"]} ${styles["savedSearchDelete"]}`}
                        onClick={() => handleDelete(item.id)}
                        type="button"
                      >
                        {t("savedSearches.delete")}
                      </button>
                    </>
                  )}
                </li>
              ))}
            </ul>
          ) : (
            <p className={styles["savedSearchEmpty"]}>{t("savedSearches.empty")}</p>
          )}
        </div>
      </details>

      {saveDialogOpen ? (
        <div
          className={styles["saveDialogBackdrop"]}
          onClick={(event) => {
            if (event.target === event.currentTarget) {
              closeSaveDialog();
            }
          }}
          role="presentation"
        >
          <div
            aria-labelledby="save-search-dialog-title"
            aria-modal="true"
            className={styles["saveDialog"]}
            ref={saveDialogRef}
            role="dialog"
            tabIndex={-1}
          >
            <h3 id="save-search-dialog-title">{t("savedSearches.save")}</h3>
            <form className={styles["saveDialogForm"]} onSubmit={handleSave}>
              <label className={styles["saveDialogField"]} htmlFor="save-search-name">
                <span>{t("savedSearches.nameLabel")}</span>
                <input
                  autoComplete="off"
                  id="save-search-name"
                  onChange={(event) => setSaveName(event.target.value)}
                  placeholder={t("savedSearches.namePlaceholder")}
                  type="text"
                  value={saveName}
                />
              </label>
              <div className={styles["saveDialogActions"]}>
                <button
                  className={styles["secondaryButton"]}
                  onClick={closeSaveDialog}
                  type="button"
                >
                  {t("savedSearches.cancel")}
                </button>
                <button className={styles["submitSmall"]} disabled={!saveName.trim()} type="submit">
                  {t("savedSearches.confirm")}
                </button>
              </div>
            </form>
          </div>
        </div>
      ) : null}
    </div>
  );
}

export function SearchPage() {
  const routeSearch = useSearch({ from: "/" });
  const search = useMemo(() => parseTorrentSearchParams(routeSearch), [routeSearch]);
  const recentSearches = useRecentSearches();
  const searchModesEnabled = isSearchModesEnabled();
  const effectiveMode: SearchMode = searchModesEnabled ? search.mode : "torrents";
  const searchParams = useMemo(() => stringifyTorrentSearchParams(search), [search]);
  const searchParamsKey = useMemo(() => JSON.stringify(searchParams), [searchParams]);
  const sanitizedFacetSelections = useMemo(
    () => sanitizeFacetSelections(search.facets, search.contentType),
    [search.contentType, search.facets],
  );
  const selectedFacetKeys = useMemo(
    () => getSelectedFacetKeys(sanitizedFacetSelections),
    [sanitizedFacetSelections],
  );
  const [expandedFacets, setExpandedFacets] = useState<Set<TorrentSearchFacetKey>>(
    () => new Set(selectedFacetKeys),
  );
  const [facetFilters, setFacetFilters] = useState<Record<TorrentSearchFacetKey, string>>(() => ({
    ...EMPTY_FACET_FILTERS,
  }));
  const activeFacetKeys = useMemo(
    () =>
      TORRENT_SEARCH_FACET_KEYS.filter(
        (key) =>
          isTorrentSearchFacetRelevant(key, search.contentType) &&
          (expandedFacets.has(key) || selectedFacetKeys.includes(key)),
      ),
    [expandedFacets, search.contentType, selectedFacetKeys],
  );
  const relevantFacetKeys = useMemo(
    () =>
      TORRENT_SEARCH_FACET_KEYS.filter((key) =>
        isTorrentSearchFacetRelevant(key, search.contentType),
      ),
    [search.contentType],
  );
  const searchKey = useMemo(
    () =>
      JSON.stringify({
        activeFacetKeys,
        searchParams,
      }),
    [activeFacetKeys, searchParams],
  );
  const pagingScopeKey = useMemo(
    () => JSON.stringify(stringifyTorrentSearchParams({ ...search, page: 1 })),
    [search],
  );
  const [draftQuery, setDraftQuery] = useState(search.query);
  const [sizeDraft, setSizeDraft] = useState<SizeDraft>(() => getSizeDraft(search));
  const [publishedRangeDraft, setPublishedRangeDraft] = useState<PublishedRangeDraft>(() =>
    getPublishedRangeDraft(search.publishedAt),
  );
  const [publishedRangeOpen, setPublishedRangeOpen] = useState(() =>
    Boolean(search.publishedAt && !isPublishedPreset(search.publishedAt)),
  );
  const [refresh, setRefresh] = useState<{ nonce: number; uncachedSearchKey: string | null }>({
    nonce: 0,
    uncachedSearchKey: null,
  });
  const [pagingState, setPagingState] = useState<SearchPagingState>(() =>
    createSearchPagingState(pagingScopeKey),
  );
  const [partialRetry, setPartialRetry] = useState<{ count: number; searchKey: string }>({
    count: 0,
    searchKey,
  });
  const [selection, setSelection] = useState<SearchSelectionState>(() => ({
    infoHashes: new Set(),
    searchParamsKey,
  }));
  const filtersRef = useRef<HTMLDetailsElement>(null);
  const navigate = useNavigate({ from: "/" });
  const notify = useToast();
  const { i18n, t } = useTranslation();
  const locale = i18n.resolvedLanguage ?? i18n.language;
  let selectedInfoHashes = selection.infoHashes;

  if (selection.searchParamsKey !== searchParamsKey) {
    selectedInfoHashes = clearSelectionOnSearchParamsChange(
      selection.infoHashes,
      selection.searchParamsKey,
      searchParamsKey,
    );
    setSelection({
      infoHashes: selectedInfoHashes,
      searchParamsKey,
    });
  }

  useEffect(() => {
    setDraftQuery(search.query);
  }, [search.query]);

  useEffect(() => {
    setSizeDraft(getSizeDraft(search));
  }, [search]);

  useEffect(() => {
    if (search.publishedAt && !isPublishedPreset(search.publishedAt)) {
      setPublishedRangeOpen(true);
      setPublishedRangeDraft(getPublishedRangeDraft(search.publishedAt));

      return;
    }

    if (search.publishedAt) {
      setPublishedRangeOpen(false);
      setPublishedRangeDraft({ end: "", start: "" });

      return;
    }

    setPublishedRangeDraft({ end: "", start: "" });
  }, [search.publishedAt]);

  useEffect(() => {
    setExpandedFacets((currentFacets) => {
      const nextFacets = new Set<TorrentSearchFacetKey>();

      for (const key of currentFacets) {
        if (isTorrentSearchFacetRelevant(key, search.contentType)) {
          nextFacets.add(key);
        }
      }

      for (const key of selectedFacetKeys) {
        nextFacets.add(key);
      }

      return areFacetKeySetsEqual(currentFacets, nextFacets) ? currentFacets : nextFacets;
    });

    setFacetFilters((currentFilters) => {
      let changed = false;
      const nextFilters = { ...currentFilters };

      for (const key of TORRENT_SEARCH_FACET_KEYS) {
        if (!isTorrentSearchFacetRelevant(key, search.contentType) && nextFilters[key]) {
          nextFilters[key] = "";
          changed = true;
        }
      }

      return changed ? nextFilters : currentFilters;
    });
  }, [search.contentType, selectedFacetKeys]);

  function navigateSearch(nextSearch: TorrentSearchState, replace = true) {
    void navigate({
      replace,
      resetScroll: false,
      search: stringifyTorrentSearchParams(nextSearch),
      to: "/",
    });
  }

  function handleSearchModeChange(mode: SearchMode) {
    navigateSearch(updateSearchMode(search, mode));
  }

  function handleQueryChange(event: ChangeEvent<HTMLInputElement>) {
    const nextValue = event.target.value;
    setDraftQuery(nextValue);

    if (nextValue.trim() === "" && search.query) {
      navigateSearch(updateQuery(search, ""));
    }
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmedQuery = draftQuery.trim();

    if (trimmedQuery) {
      recordRecentSearch(trimmedQuery);
    }

    navigateSearch(updateQuery(search, trimmedQuery));
  }

  function handleRecentSearch(query: string) {
    navigateSearch(updateQuery(search, query));
  }

  function handleRefresh() {
    setRefresh((currentRefresh) => ({
      nonce: currentRefresh.nonce + 1,
      uncachedSearchKey: searchKey,
    }));
  }

  function handlePageChange(page: number) {
    navigateSearch({ ...search, page }, false);
  }

  function handlePageSizeChange(event: ChangeEvent<HTMLSelectElement>) {
    const limit = Number.parseInt(event.target.value, 10);

    if (!PAGE_SIZE_OPTIONS.some((pageSize) => pageSize === limit)) {
      return;
    }

    navigateSearch({
      ...search,
      limit,
      page: 1,
    });
  }

  function handleContentTypeChange(contentType: ContentTypeSelection | undefined) {
    navigateSearch({
      ...search,
      contentType,
      facets: sanitizeFacetSelections(search.facets, contentType),
      page: 1,
    });
  }

  function handleOrderChange(event: ChangeEvent<HTMLSelectElement>) {
    const option = ORDER_OPTIONS.find((orderOption) => orderOption.field === event.target.value);

    if (!option || (option.field === "relevance" && !search.query)) {
      return;
    }

    navigateSearch({
      ...search,
      descending: getDefaultDescending(option.field),
      order: option.field,
      page: 1,
    });
  }

  function handleDirectionToggle() {
    navigateSearch({
      ...search,
      descending: !search.descending,
      page: 1,
    });
  }

  function handleSizeApply(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    navigateSearch({
      ...search,
      maxSize: parseSizeInput(sizeDraft.max),
      maxSizeUnit: sizeDraft.maxUnit,
      minSize: parseSizeInput(sizeDraft.min),
      minSizeUnit: sizeDraft.minUnit,
      page: 1,
    });
  }

  function handleSizeClear() {
    setSizeDraft({
      max: "",
      maxUnit: DEFAULT_SIZE_UNIT,
      min: "",
      minUnit: DEFAULT_SIZE_UNIT,
    });
    navigateSearch({
      ...search,
      maxSize: undefined,
      maxSizeUnit: DEFAULT_SIZE_UNIT,
      minSize: undefined,
      minSizeUnit: DEFAULT_SIZE_UNIT,
      page: 1,
    });
  }

  function handlePublishedChange(eventOrValue: ChangeEvent<HTMLSelectElement> | string) {
    const value = typeof eventOrValue === "string" ? eventOrValue : eventOrValue.target.value;

    if (value === PUBLISHED_CUSTOM_RANGE_VALUE) {
      setPublishedRangeOpen(true);
      setPublishedRangeDraft(getPublishedRangeDraft(search.publishedAt));
      navigateSearch({
        ...search,
        page: 1,
        publishedAt: undefined,
      });

      return;
    }

    setPublishedRangeOpen(false);
    setPublishedRangeDraft({ end: "", start: "" });
    navigateSearch({
      ...search,
      page: 1,
      publishedAt: isPublishedPreset(value) ? value : undefined,
    });
  }

  function handlePublishedRangeChange(field: keyof PublishedRangeDraft, value: string) {
    const nextDraft = {
      ...publishedRangeDraft,
      [field]: value,
    };
    setPublishedRangeDraft(nextDraft);

    if (!isPublishedRangeDraftComplete(nextDraft)) {
      return;
    }

    const publishedAt = formatPublishedRangeValue(nextDraft.start, nextDraft.end);

    if (!publishedAt) {
      return;
    }

    navigateSearch({
      ...search,
      page: 1,
      publishedAt,
    });
  }

  function handleFacetExpandedChange(key: TorrentSearchFacetKey, expanded: boolean) {
    if (!expanded) {
      setFacetFilters((currentFilters) =>
        currentFilters[key]
          ? {
              ...currentFilters,
              [key]: "",
            }
          : currentFilters,
      );
    }

    setExpandedFacets((currentFacets) => {
      const nextFacets = new Set(currentFacets);

      if (expanded) {
        nextFacets.add(key);
      } else {
        nextFacets.delete(key);
      }

      return areFacetKeySetsEqual(currentFacets, nextFacets) ? currentFacets : nextFacets;
    });
  }

  function handleFacetValueChange(key: TorrentSearchFacetKey, value: string, checked: boolean) {
    navigateSearch({
      ...search,
      facets: updateFacetSelection(sanitizedFacetSelections, key, value, checked),
      page: 1,
    });
  }

  function handleFacetClear(key: TorrentSearchFacetKey) {
    const nextFacets: TorrentSearchFacetSelections = { ...sanitizedFacetSelections };
    delete nextFacets[key];

    navigateSearch({
      ...search,
      facets: nextFacets,
      page: 1,
    });
  }

  function handleResetFilters() {
    setExpandedFacets(new Set());
    setFacetFilters({ ...EMPTY_FACET_FILTERS });
    setSizeDraft({
      max: "",
      maxUnit: DEFAULT_SIZE_UNIT,
      min: "",
      minUnit: DEFAULT_SIZE_UNIT,
    });
    setPublishedRangeOpen(false);
    setPublishedRangeDraft({ end: "", start: "" });
    navigateSearch({
      ...search,
      contentType: undefined,
      facets: {},
      maxSize: undefined,
      maxSizeUnit: DEFAULT_SIZE_UNIT,
      minSize: undefined,
      minSizeUnit: DEFAULT_SIZE_UNIT,
      page: 1,
      publishedAt: undefined,
    });
  }

  function handleActiveFilterRemove(filter: ActiveFilter) {
    switch (filter.kind) {
      case "contentType":
        handleContentTypeChange(undefined);
        return;
      case "facet":
        handleFacetValueChange(filter.facetKey, filter.value, false);
        return;
      case "published":
        handlePublishedChange("");
        return;
      case "size":
        handleSizeClear();
        return;
    }
  }

  function handleCloseFilters() {
    const filters = filtersRef.current;
    filters?.removeAttribute("open");
    filters?.querySelector("summary")?.focus();
  }

  function setCurrentSelection(updater: (currentSelection: Set<string>) => Set<string>) {
    setSelection((currentSelection) => {
      const currentInfoHashes =
        currentSelection.searchParamsKey === searchParamsKey
          ? currentSelection.infoHashes
          : clearSelectionOnSearchParamsChange(
              currentSelection.infoHashes,
              currentSelection.searchParamsKey,
              searchParamsKey,
            );
      const nextInfoHashes = updater(currentInfoHashes);

      if (
        currentSelection.searchParamsKey === searchParamsKey &&
        nextInfoHashes === currentSelection.infoHashes
      ) {
        return currentSelection;
      }

      return {
        infoHashes: nextInfoHashes,
        searchParamsKey,
      };
    });
  }

  function handleResultSelectionChange(infoHash: string, checked: boolean) {
    setCurrentSelection((currentSelection) =>
      toggleInfoHashSelection(currentSelection, infoHash, checked),
    );
  }

  function handlePageSelectionToggle() {
    setCurrentSelection((currentSelection) =>
      togglePageSelection(currentSelection, pageInfoHashes),
    );
  }

  function handleClearSelection() {
    setCurrentSelection(() => new Set());
  }

  async function handleCopyHash(infoHash: string) {
    try {
      await navigator.clipboard.writeText(infoHash);
      notify({ message: t("toast.hashCopied") });
    } catch {
      notify({ message: t("toast.hashCopyFailed"), tone: "error" });
    }
  }

  async function handleCopyMagnet(magnetUri: string) {
    try {
      await navigator.clipboard.writeText(magnetUri);
      notify({
        message: t("toast.magnetCopied"),
      });
    } catch {
      notify({
        message: t("toast.magnetCopyFailed"),
        tone: "error",
      });
    }
  }

  const appLoadMs = useMemo(() => {
    const [nav] = performance.getEntriesByType("navigation") as PerformanceNavigationTiming[];

    if (!nav || nav.loadEventEnd <= 0) {
      return null;
    }

    return Math.round(nav.loadEventEnd - nav.startTime);
  }, []);
  const currentPagingState = resetPagingStateForScope(pagingState, pagingScopeKey);
  const isWaitingForPageOneNavigation =
    currentPagingState.restartingToNonce !== null && search.page !== 1;
  const {
    answer: result,
    error: searchError,
    isError: isSearchError,
    isFetching: isSearchFetching,
    isPending: isSearchPending,
    isPlaceholderData: isSearchPlaceholderData,
    isSuccess: isSearchSuccess,
    refetch: refetchSearch,
    tookMs,
  } = useQuestion(
    "searchTorrents",
    getTorrentSearch(search, {
      activeFacetKeys,
      noCache: refresh.uncachedSearchKey === searchKey,
    }),
    {
      again: refresh.nonce,
      enabled: effectiveMode === "torrents" && !isWaitingForPageOneNavigation,
      keepPrevious: true,
    },
  );

  const pagingEvaluation = evaluateSearchPage({
    currentNonce: refresh.nonce,
    isError: isSearchError,
    isPlaceholderData: isSearchPlaceholderData,
    page: search.page,
    result,
    state: currentPagingState,
  });
  const isBackendRestarting =
    pagingEvaluation.kind === "auto_restart" || pagingEvaluation.kind === "restarting";
  const isBackendSwitchBlocked = pagingEvaluation.kind === "restart_required";
  const partialRetryCount = partialRetry.searchKey === searchKey ? partialRetry.count : 0;
  const partialPageStatus = getPartialPageStatus(result, partialRetryCount);
  const otherIncompleteParts = partialPageStatus.isUncertainEnd
    ? partialPageStatus.incompleteParts.filter((part) => part !== "time")
    : partialPageStatus.incompleteParts;

  useEffect(() => {
    if (effectiveMode !== "torrents") {
      return;
    }

    if (pagingEvaluation.kind === "complete_restart") {
      setPagingState(pagingEvaluation.nextState);

      return;
    }

    if (pagingEvaluation.kind === "auto_restart") {
      const nextNonce = refresh.nonce + 1;
      setPagingState({
        ...currentPagingState,
        autoRestarts: currentPagingState.autoRestarts + 1,
        establishedBackend: null,
        restartedFrom: { from: pagingEvaluation.from, to: pagingEvaluation.to },
        restartingToNonce: nextNonce,
      });
      setRefresh({
        nonce: nextNonce,
        uncachedSearchKey: null,
      });
      void navigate({
        replace: true,
        resetScroll: false,
        search: stringifyTorrentSearchParams({ ...search, page: 1 }),
        to: "/",
      });

      return;
    }

    if (
      pagingEvaluation.kind === "ready" &&
      result &&
      !isSearchPlaceholderData &&
      result.backend !== null
    ) {
      const shouldClearRestartNotice = search.page > 1 && currentPagingState.restartedFrom !== null;

      if (
        pagingState.scopeKey !== pagingScopeKey ||
        currentPagingState.establishedBackend !== result.backend ||
        shouldClearRestartNotice
      ) {
        setPagingState({
          ...currentPagingState,
          establishedBackend: result.backend,
          restartedFrom: shouldClearRestartNotice ? null : currentPagingState.restartedFrom,
        });
      }

      return;
    }

    if (pagingState.scopeKey !== pagingScopeKey) {
      setPagingState(currentPagingState);
    }
  }, [
    currentPagingState,
    effectiveMode,
    isSearchPlaceholderData,
    navigate,
    pagingEvaluation,
    pagingScopeKey,
    pagingState.scopeKey,
    refresh.nonce,
    result,
    search,
  ]);

  function handleManualRestartFromPageOne(from: SearchBackend, to: SearchBackend) {
    const nextNonce = refresh.nonce + 1;
    setPagingState({
      ...createSearchPagingState(pagingScopeKey),
      restartedFrom: { from, to },
      restartingToNonce: nextNonce,
    });
    setRefresh({
      nonce: nextNonce,
      uncachedSearchKey: null,
    });
    navigateSearch({ ...search, page: 1 }, true);
  }

  function handlePartialRetry() {
    if (partialRetryCount >= MAX_PARTIAL_PAGE_RETRIES || isBusy) {
      return;
    }

    setPartialRetry({ count: partialRetryCount + 1, searchKey });
    setRefresh((currentRefresh) => ({
      nonce: currentRefresh.nonce + 1,
      uncachedSearchKey: searchKey,
    }));
  }

  const pageItems = result?.items ?? EMPTY_SEARCH_ITEMS;
  const pageInfoHashes = useMemo(() => pageItems.map((item) => item.infoHash), [pageItems]);
  const pageSelection = useMemo(
    () => getPageSelectionState(selectedInfoHashes, pageInfoHashes),
    [pageInfoHashes, selectedInfoHashes],
  );
  const selectedItems = useMemo<TorrentActionItem[]>(() => {
    // A torrent can be on the page several times, once for each content.
    const items = new Map<string, TorrentActionItem>();

    for (const { infoHash, torrent } of pageItems) {
      if (selectedInfoHashes.has(infoHash)) {
        items.set(infoHash, {
          createdAt: torrent.createdAt,
          infoHash,
          magnetUri: torrent.magnetUri,
        });
      }
    }

    return [...items.values()];
  }, [pageItems, selectedInfoHashes]);
  const resultCount = result?.total.count ?? 0;
  const isBrowse = search.query.length === 0;
  const hasResults = Boolean(result && result.items.length > 0);
  const isBusy = isSearchPending || isSearchFetching;
  const contentTypeAggregations = result?.facets.content_type ?? [];
  // The headline count mirrors the Angular UI: sum the (exact) contentType facet
  // buckets rather than result.total, which is the budgeted_count fallback —
  // a PostgreSQL planner row estimate (Plan Rows) that is wildly off for narrow
  // full-text queries (e.g. "About 669 results" for a query with 4 matches). The
  // facet aggregation is exact whenever no bucket reports isEstimate.
  const totalContentTypeCount =
    contentTypeAggregations.length > 0
      ? contentTypeAggregations.reduce((sum, agg) => sum + agg.count, 0)
      : resultCount;
  const totalContentTypeIsEstimate =
    contentTypeAggregations.length > 0
      ? contentTypeAggregations.some((agg) => agg.isEstimate)
      : Boolean(result?.total.isEstimate);
  const totalCountLabel = totalContentTypeIsEstimate
    ? t("search.resultsCountEstimate", { count: totalContentTypeCount })
    : t("search.resultsCount", { count: totalContentTypeCount });
  const contentTypeOptions = getContentTypeOptions(contentTypeAggregations, search.contentType, t);
  const hasSizeFilter = Boolean(search.minSize || search.maxSize);
  const activeFilters = getActiveFilters(search, selectedFacetKeys, sanitizedFacetSelections, t);
  const activeFilterCount = activeFilters.length;
  const hasActiveFilters = activeFilterCount > 0;
  const publishedRangeInvalid = isPublishedRangeDraftInvalid(publishedRangeDraft);
  const publishedSelectValue = publishedRangeOpen
    ? PUBLISHED_CUSTOM_RANGE_VALUE
    : (search.publishedAt ?? "");
  const simplifiedQuery = simplifyQuery(search.query);
  const showHelpfulEmptyState = Boolean(search.query || hasActiveFilters);
  const orderOptions: ReactNode[] = [];

  for (const option of ORDER_OPTIONS) {
    if (option.field === "relevance" && !search.query) {
      continue;
    }

    orderOptions.push(
      <option key={option.field} value={option.field}>
        {t(`search.ordering.${option.field}`)}
      </option>,
    );
  }

  return (
    <section className={styles["root"]}>
      <h1 className={styles["srOnly"]}>{t("search.pageTitle")}</h1>
      {searchModesEnabled ? (
        <nav aria-label={t("search.modes.label")} className={styles["modeSwitch"]}>
          {SEARCH_MODES.map((mode) => (
            <button
              aria-pressed={effectiveMode === mode}
              data-active={effectiveMode === mode ? "true" : undefined}
              key={mode}
              onClick={() => handleSearchModeChange(mode)}
              type="button"
            >
              {t(`search.modes.${mode}`)}
            </button>
          ))}
        </nav>
      ) : null}
      {effectiveMode === "files" ? (
        <Suspense fallback={<ListSkeleton ariaLabel={t("fileSearch.loading")} rows={6} />}>
          <LazyFileSearchView />
        </Suspense>
      ) : null}
      {effectiveMode === "paths" ? (
        <Suspense fallback={<ListSkeleton ariaLabel={t("paths.loading")} rows={6} />}>
          <LazyPathBrowseView />
        </Suspense>
      ) : null}
      {effectiveMode === "torrents" ? (
        <>
          <div className={styles["searchArea"]}>
            <form className={styles["searchForm"]} onSubmit={handleSubmit} role="search">
              <label className={styles["label"]} htmlFor="torrent-search">
                {t("search.inputLabel")}
              </label>
              <div className={styles["searchControl"]}>
                <input
                  autoComplete="off"
                  className={styles["input"]}
                  id="torrent-search"
                  onChange={handleQueryChange}
                  placeholder={t("search.placeholder")}
                  type="search"
                  value={draftQuery}
                />
                <button className={styles["submit"]} type="submit">
                  {t("search.submit")}
                </button>
              </div>
            </form>

            {isBrowse && recentSearches.length > 0 ? (
              <section aria-label={t("search.recentTitle")} className={styles["recentSearches"]}>
                <div className={styles["recentSearchesHeader"]}>
                  <h2>{t("search.recentTitle")}</h2>
                  <button
                    aria-label={t("search.recentClear")}
                    className={styles["recentClear"]}
                    onClick={clearRecentSearches}
                    type="button"
                  >
                    {t("search.clear")}
                  </button>
                </div>
                <div className={styles["chipRow"]}>
                  {recentSearches.map((recent) => (
                    <button
                      className={`${styles["chip"]} ${styles["recentChip"]}`}
                      key={recent}
                      onClick={() => handleRecentSearch(recent)}
                      type="button"
                    >
                      <span>{recent}</span>
                    </button>
                  ))}
                </div>
              </section>
            ) : null}
          </div>

          <div className={styles["primaryControls"]}>
            <section className={styles["filterBlock"]}>
              <h2>{t("search.contentType")}</h2>
              <div className={styles["chipRow"]}>
                <button
                  aria-pressed={!search.contentType}
                  className={styles["chip"]}
                  data-active={!search.contentType ? "true" : undefined}
                  onClick={() => handleContentTypeChange(undefined)}
                  type="button"
                >
                  <span>{t("search.contentTypeAll")}</span>
                  <small>
                    {formatIntEstimate(
                      totalContentTypeCount,
                      totalContentTypeIsEstimate,
                      2,
                      locale,
                    )}
                  </small>
                </button>
                {contentTypeOptions.map((option) => (
                  <button
                    aria-pressed={search.contentType === option.value}
                    className={styles["chip"]}
                    data-active={search.contentType === option.value ? "true" : undefined}
                    key={option.value}
                    onClick={() => handleContentTypeChange(option.value)}
                    type="button"
                  >
                    <span>{option.label}</span>
                    <small>{formatIntEstimate(option.count, option.isEstimate, 2, locale)}</small>
                  </button>
                ))}
              </div>
            </section>
            <section className={styles["filterBlock"]}>
              <h2>{t("search.sort")}</h2>
              <div className={styles["sortBar"]}>
                <label>
                  <span>{t("search.orderBy")}</span>
                  <select onChange={handleOrderChange} value={search.order}>
                    {orderOptions}
                  </select>
                </label>
                <button
                  aria-label={t("search.toggleSortDirection")}
                  className={styles["secondaryButton"]}
                  onClick={handleDirectionToggle}
                  type="button"
                >
                  {search.descending ? t("search.descending") : t("search.ascending")}
                </button>
              </div>
            </section>
            <SavedSearchControls params={searchParams} suggestedName={search.query} />
          </div>

          <details className={styles["filters"]} ref={filtersRef}>
            <summary
              aria-label={
                activeFilterCount > 0
                  ? t("search.filtersSummaryActive", { count: activeFilterCount })
                  : t("search.filtersSummary")
              }
            >
              {t("search.filtersSummary")}
              {activeFilterCount > 0 ? (
                <span className={styles["filterBadge"]}>{activeFilterCount}</span>
              ) : null}
            </summary>
            <button
              aria-label={t("search.closeFilters")}
              className={styles["filtersScrim"]}
              onClick={handleCloseFilters}
              tabIndex={-1}
              type="button"
            />
            <div className={styles["filtersBody"]}>
              <div className={styles["filtersSheetHeader"]}>
                <h2>{t("search.filtersSummary")}</h2>
                <button
                  className={styles["secondaryButton"]}
                  onClick={handleCloseFilters}
                  type="button"
                >
                  {t("search.closeFilters")}
                </button>
              </div>
              {hasActiveFilters ? (
                <div className={styles["filtersToolbar"]}>
                  <button
                    className={styles["secondaryButton"]}
                    onClick={handleResetFilters}
                    type="button"
                  >
                    {t("facets.reset")}
                  </button>
                </div>
              ) : null}

              <section className={styles["filterBlock"]}>
                <h2>{t("search.sizeFilter")}</h2>
                <form className={styles["sizeForm"]} onSubmit={handleSizeApply}>
                  <label>
                    <span>{t("search.minSize")}</span>
                    <input
                      min="0"
                      onChange={(event) =>
                        setSizeDraft((current) => ({ ...current, min: event.target.value }))
                      }
                      type="number"
                      value={sizeDraft.min}
                    />
                  </label>
                  <label>
                    <span>{t("search.minSizeUnit")}</span>
                    <select
                      onChange={(event) =>
                        setSizeDraft((current) => ({
                          ...current,
                          minUnit: event.target.value as SizeUnit,
                        }))
                      }
                      value={sizeDraft.minUnit}
                    >
                      {SIZE_UNITS.map((unit) => (
                        <option key={unit} value={unit}>
                          {t(`search.sizeUnits.${unit}`)}
                        </option>
                      ))}
                    </select>
                  </label>
                  <label>
                    <span>{t("search.maxSize")}</span>
                    <input
                      min="0"
                      onChange={(event) =>
                        setSizeDraft((current) => ({ ...current, max: event.target.value }))
                      }
                      type="number"
                      value={sizeDraft.max}
                    />
                  </label>
                  <label>
                    <span>{t("search.maxSizeUnit")}</span>
                    <select
                      onChange={(event) =>
                        setSizeDraft((current) => ({
                          ...current,
                          maxUnit: event.target.value as SizeUnit,
                        }))
                      }
                      value={sizeDraft.maxUnit}
                    >
                      {SIZE_UNITS.map((unit) => (
                        <option key={unit} value={unit}>
                          {t(`search.sizeUnits.${unit}`)}
                        </option>
                      ))}
                    </select>
                  </label>
                  <div className={styles["filterActions"]}>
                    <button className={styles["submitSmall"]} type="submit">
                      {t("search.apply")}
                    </button>
                    <button
                      className={styles["secondaryButton"]}
                      disabled={!hasSizeFilter && !sizeDraft.min && !sizeDraft.max}
                      onClick={handleSizeClear}
                      type="button"
                    >
                      {t("search.clear")}
                    </button>
                  </div>
                </form>
              </section>

              <section className={styles["filterBlock"]}>
                <h2>{t("search.publishedFilter")}</h2>
                <label className={styles["publishedSelect"]}>
                  <span>{t("search.published")}</span>
                  <select onChange={handlePublishedChange} value={publishedSelectValue}>
                    <option value="">{t("search.publishedAny")}</option>
                    {PUBLISHED_PRESETS.map((preset) => (
                      <option key={preset.value} value={preset.value}>
                        {t(preset.labelKey)}
                      </option>
                    ))}
                    <option value={PUBLISHED_CUSTOM_RANGE_VALUE}>
                      {t("search.publishedCustomRange")}
                    </option>
                  </select>
                </label>
                {publishedRangeOpen ? (
                  <div className={styles["publishedRange"]}>
                    <label>
                      <span>{t("search.publishedRangeStart")}</span>
                      <input
                        aria-invalid={publishedRangeInvalid}
                        max={publishedRangeDraft.end || undefined}
                        onChange={(event) =>
                          handlePublishedRangeChange("start", event.target.value)
                        }
                        type="date"
                        value={publishedRangeDraft.start}
                      />
                    </label>
                    <label>
                      <span>{t("search.publishedRangeEnd")}</span>
                      <input
                        aria-invalid={publishedRangeInvalid}
                        min={publishedRangeDraft.start || undefined}
                        onChange={(event) => handlePublishedRangeChange("end", event.target.value)}
                        type="date"
                        value={publishedRangeDraft.end}
                      />
                    </label>
                    {publishedRangeInvalid ? (
                      <p className={styles["fieldError"]} role="alert">
                        {t("search.publishedRangeInvalid")}
                      </p>
                    ) : null}
                  </div>
                ) : null}
              </section>

              <div className={styles["facetGroups"]}>
                {relevantFacetKeys.map((key) => {
                  const selectedValues = sanitizedFacetSelections[key] ?? [];
                  const selectedValueSet = new Set(selectedValues);
                  const options = getDynamicFacetOptions(result?.facets, key, selectedValues, t);
                  const facetFilter = facetFilters[key].trim().toLocaleLowerCase();
                  const filteredOptions = facetFilter
                    ? options.filter((option) =>
                        option.label.toLocaleLowerCase().includes(facetFilter),
                      )
                    : options;
                  const isExpanded = expandedFacets.has(key);
                  const hasSelections = selectedValues.length > 0;

                  return (
                    <details
                      className={styles["facetGroup"]}
                      data-selected={hasSelections ? "true" : undefined}
                      key={key}
                      onToggle={(event) => handleFacetExpandedChange(key, event.currentTarget.open)}
                      open={isExpanded}
                    >
                      <summary>
                        <span>{t(`facets.${key}`)}</span>
                        {hasSelections ? (
                          <small>{selectedValues.length.toLocaleString(locale)}</small>
                        ) : null}
                      </summary>
                      <div className={styles["facetGroupBody"]}>
                        {hasSelections ? (
                          <div className={styles["facetActions"]}>
                            <button
                              className={styles["secondaryButton"]}
                              onClick={() => handleFacetClear(key)}
                              type="button"
                            >
                              {t("facets.clear")}
                            </button>
                          </div>
                        ) : null}
                        {options.length > 15 ? (
                          <label className={styles["facetSearch"]}>
                            <span>{t("facets.searchLabel", { facet: t(`facets.${key}`) })}</span>
                            <input
                              autoComplete="off"
                              onChange={(event) =>
                                setFacetFilters((currentFilters) => ({
                                  ...currentFilters,
                                  [key]: event.target.value,
                                }))
                              }
                              placeholder={t("facets.searchPlaceholder")}
                              type="search"
                              value={facetFilters[key]}
                            />
                          </label>
                        ) : null}
                        {filteredOptions.length ? (
                          <ul className={styles["facetOptionList"]}>
                            {filteredOptions.map((option) => (
                              <li key={option.value}>
                                <label className={styles["facetOption"]}>
                                  <input
                                    checked={selectedValueSet.has(option.value)}
                                    onChange={(event) =>
                                      handleFacetValueChange(
                                        key,
                                        option.value,
                                        event.target.checked,
                                      )
                                    }
                                    type="checkbox"
                                  />
                                  <span>{option.label}</span>
                                  <small>
                                    {formatIntEstimate(option.count, option.isEstimate, 2, locale)}
                                  </small>
                                </label>
                              </li>
                            ))}
                          </ul>
                        ) : (
                          <p className={styles["facetEmpty"]}>{t("facets.none")}</p>
                        )}
                      </div>
                    </details>
                  );
                })}
              </div>
            </div>
          </details>

          {isSearchPending || isBackendRestarting ? (
            <div className={styles["resultsShell"]}>
              {isBackendRestarting ? (
                <div className={styles["searchNotice"]} role="status">
                  <p>{t("search.backendRestarting")}</p>
                </div>
              ) : null}
              <ListSkeleton
                ariaLabel={
                  isBackendRestarting ? t("search.backendRestarting") : t("search.loading")
                }
                rows={6}
              />
            </div>
          ) : null}

          {isSearchError ? (
            <div className={styles["resultsShell"]}>
              <QueryError error={searchError} onRetry={() => void refetchSearch()} />
            </div>
          ) : null}

          {isBackendSwitchBlocked && pagingEvaluation.kind === "restart_required" ? (
            <div className={styles["resultsShell"]}>
              <div className={styles["searchNotice"]} role="status">
                <p>
                  {t("search.backendSwitchBlocked", {
                    from: t(`search.backends.${pagingEvaluation.from}`),
                    to: t(`search.backends.${pagingEvaluation.to}`),
                  })}
                </p>
                <div className={styles["searchNoticeActions"]}>
                  <button
                    className={styles["submitSmall"]}
                    onClick={() =>
                      handleManualRestartFromPageOne(pagingEvaluation.from, pagingEvaluation.to)
                    }
                    type="button"
                  >
                    {t("search.restartFromPageOne")}
                  </button>
                </div>
              </div>
            </div>
          ) : null}

          {isSearchSuccess && !isBackendRestarting && !isBackendSwitchBlocked ? (
            <div className={styles["resultsShell"]}>
              {hasActiveFilters ? (
                <div
                  aria-label={t("search.filtersApplied")}
                  className={styles["activeFilterRow"]}
                  role="group"
                >
                  {activeFilters.map((filter) => (
                    <button
                      aria-label={t("search.removeFilter", { filter: filter.label })}
                      className={styles["activeFilterChip"]}
                      key={filter.id}
                      onClick={() => handleActiveFilterRemove(filter)}
                      type="button"
                    >
                      <span>{filter.label}</span>
                      <span aria-hidden="true" className={styles["activeFilterRemoveIcon"]}>
                        ×
                      </span>
                    </button>
                  ))}
                  <button
                    className={styles["activeFilterClear"]}
                    onClick={handleResetFilters}
                    type="button"
                  >
                    {t("search.clearAllFilters")}
                  </button>
                </div>
              ) : null}
              <div className={styles["resultsToolbar"]}>
                <div>
                  <p className={styles["resultsEyebrow"]}>
                    {isBrowse ? t("search.browseEyebrow") : search.query}
                  </p>
                  <h2 className={styles["resultsTitle"]}>{totalCountLabel}</h2>
                  {tookMs !== undefined ? (
                    <p className={styles["latency"]}>
                      {t("search.fetchedIn", { ms: tookMs.toLocaleString(locale) })}
                      {appLoadMs !== null
                        ? " \u00b7 " +
                          t("search.appLoadedIn", { ms: appLoadMs.toLocaleString(locale) })
                        : null}
                    </p>
                  ) : null}
                </div>
                <div className={styles["resultsActions"]}>
                  <label className={styles["selectAllControl"]}>
                    <IndeterminateCheckbox
                      aria-label={
                        pageSelection.allSelected
                          ? t("actions.deselectPage")
                          : t("actions.selectPage")
                      }
                      checked={pageSelection.allSelected}
                      disabled={!hasResults}
                      indeterminate={pageSelection.partiallySelected}
                      onChange={handlePageSelectionToggle}
                    />
                    <span>
                      {selectedItems.length > 0
                        ? t("actions.selectedCount", { count: selectedItems.length })
                        : t("actions.selectPage")}
                    </span>
                  </label>
                  <button
                    className={styles["secondaryButton"]}
                    disabled={isBusy}
                    onClick={handleRefresh}
                    type="button"
                  >
                    {t("search.refresh")}
                  </button>
                </div>
              </div>

              {currentPagingState.restartedFrom ? (
                <div className={styles["searchNotice"]} role="status">
                  <p>
                    {t("search.backendRestarted", {
                      from: t(`search.backends.${currentPagingState.restartedFrom.from}`),
                      to: t(`search.backends.${currentPagingState.restartedFrom.to}`),
                    })}
                  </p>
                </div>
              ) : null}

              {!isSearchPlaceholderData && result?.fallback ? (
                <div className={styles["searchNotice"]} role="status">
                  <p>
                    {t("search.fallbackNotice", {
                      reason: t(`search.fallbackReasons.${result.fallback}`),
                    })}
                  </p>
                </div>
              ) : null}

              {otherIncompleteParts.length > 0 ? (
                <div className={styles["searchNotice"]} role="status">
                  <p>
                    {t("search.incompleteNotice", {
                      parts: otherIncompleteParts
                        .map((part) => t(`search.incompleteParts.${part}`))
                        .join(", "),
                    })}
                  </p>
                </div>
              ) : null}

              {selectedItems.length > 0 ? (
                <Suspense
                  fallback={
                    <div className={styles["bulkActionsFallback"]} role="status">
                      {t("actions.loading")}
                    </div>
                  }
                >
                  <LazyTorrentBulkActionsBar
                    items={selectedItems}
                    onClearSelection={handleClearSelection}
                  />
                </Suspense>
              ) : null}

              {hasResults && result ? (
                <ul className={styles["resultsList"]}>
                  {result.items.map((item) => {
                    const title = getResultTitle(item);
                    const titleSegments = highlightMatches(title, search.query);
                    const torrentName = item.torrent.name.trim();
                    const showTorrentName = torrentName !== title;
                    const selected = selectedInfoHashes.has(item.infoHash);
                    const dhtSeenTooltip = getDhtSeenTooltip(item, {
                      count: t("search.dhtSeenCount"),
                      first: t("search.dhtFirstSeen"),
                      last: t("search.dhtLastSeen"),
                    });

                    return (
                      <li
                        className={styles["resultItem"]}
                        data-selected={selected ? "true" : undefined}
                        key={item.infoHash}
                      >
                        <label className={styles["resultSelect"]}>
                          <input
                            aria-label={
                              selected
                                ? t("actions.deselectResult", { title })
                                : t("actions.selectResult", { title })
                            }
                            checked={selected}
                            onChange={(event) =>
                              handleResultSelectionChange(item.infoHash, event.target.checked)
                            }
                            type="checkbox"
                          />
                        </label>
                        <div className={styles["resultMain"]}>
                          <span
                            aria-label={t("search.contentTypeBadge", {
                              type: getContentTypeLabel(item.contentType, t),
                            })}
                            className={styles["contentTypeBadge"]}
                            data-content-type={item.contentType ?? "unknown"}
                          >
                            {getContentTypeLabel(item.contentType, t)}
                          </span>
                          <h2>
                            <Link
                              aria-label={title}
                              className={styles["resultTitleLink"]}
                              params={{ infoHash: item.infoHash }}
                              to="/torrents/$infoHash"
                            >
                              {titleSegments.map((segment, index) =>
                                segment.match ? (
                                  <mark className={styles["mark"]} key={`match:${index}`}>
                                    {segment.text}
                                  </mark>
                                ) : (
                                  <span key={`text:${index}`}>{segment.text}</span>
                                ),
                              )}
                            </Link>
                          </h2>
                          {showTorrentName ? <p>{item.torrent.name}</p> : null}
                        </div>
                        <dl className={styles["resultMeta"]}>
                          <div>
                            <dt>{t("search.size")}</dt>
                            <dd>{formatFileSize(item.torrent.size)}</dd>
                          </div>
                          <div>
                            <dt>{t("search.published")}</dt>
                            <dd>
                              {item.publishedAt ? (
                                <time dateTime={item.publishedAt} title={item.publishedAt}>
                                  {formatRelativeTime(item.publishedAt, undefined, locale)}
                                </time>
                              ) : (
                                t("detail.unknown")
                              )}
                            </dd>
                          </div>
                          {item.dhtLastSeenAt ? (
                            <div>
                              <dt>{t("search.dhtSeen")}</dt>
                              <dd title={dhtSeenTooltip}>
                                {t("search.dhtSeenSummary", {
                                  seenCount: item.dhtSeenCount.toLocaleString(locale),
                                  time: formatRelativeTime(item.dhtLastSeenAt, undefined, locale),
                                })}
                              </dd>
                            </div>
                          ) : null}
                          <div>
                            <dt>{t("search.peers")}</dt>
                            <dd>{getPeerLabel(item, locale)}</dd>
                          </div>
                          {getDisplayFilesCount(item.torrent) != null ? (
                            <div>
                              <dt>{t("search.files")}</dt>
                              <dd>{getDisplayFilesCount(item.torrent)?.toLocaleString(locale)}</dd>
                            </div>
                          ) : null}
                          <div>
                            <dt>{t("search.infoHash")}</dt>
                            <dd>
                              <button
                                className={styles["hashButton"]}
                                onClick={() => void handleCopyHash(item.infoHash)}
                                title={item.infoHash}
                                type="button"
                              >
                                <code>{item.infoHash}</code>
                              </button>
                            </dd>
                          </div>
                        </dl>
                        {renderResultExtensions(item.torrent.fileExtensions, t)}
                        <div className={styles["magnetActions"]}>
                          <a
                            aria-label={t("search.openMagnetLink", { title })}
                            className={styles["magnetLink"]}
                            href={item.torrent.magnetUri}
                            rel="noopener"
                          >
                            {t("search.magnet")}
                          </a>
                          <button
                            aria-label={t("search.copyMagnetLink", { title })}
                            className={styles["copyButton"]}
                            onClick={() => void handleCopyMagnet(item.torrent.magnetUri)}
                            type="button"
                          >
                            {t("search.copyMagnet")}
                          </button>
                        </div>
                      </li>
                    );
                  })}
                </ul>
              ) : (
                <div className={styles["emptyState"]}>
                  <h1>
                    {showHelpfulEmptyState ? t("search.noResultsTitle") : t("search.emptyTitle")}
                  </h1>
                  <p>{showHelpfulEmptyState ? t("search.noResultsBody") : t("search.emptyBody")}</p>
                  {showHelpfulEmptyState && hasActiveFilters ? (
                    <p className={styles["emptyFilterSummary"]}>
                      <strong>{t("search.filtersApplied")}:</strong>{" "}
                      {activeFilters.map((filter) => filter.label).join(", ")}
                    </p>
                  ) : null}
                  {showHelpfulEmptyState &&
                  (hasActiveFilters || simplifiedQuery !== search.query) ? (
                    <div className={styles["emptyActions"]}>
                      {hasActiveFilters ? (
                        <button
                          className={styles["submitSmall"]}
                          onClick={handleResetFilters}
                          type="button"
                        >
                          {t("search.clearFiltersRetry")}
                        </button>
                      ) : null}
                      {simplifiedQuery !== search.query ? (
                        <button
                          className={styles["secondaryButton"]}
                          onClick={() => navigateSearch(updateQuery(search, simplifiedQuery))}
                          type="button"
                        >
                          {t("search.searchInsteadFor", { query: simplifiedQuery })}
                        </button>
                      ) : null}
                    </div>
                  ) : null}
                </div>
              )}

              {partialPageStatus.isUncertainEnd ? (
                <div className={styles["searchNotice"]} role="status">
                  <p>{t("search.partialEndUncertain")}</p>
                  {partialPageStatus.canRetry ? (
                    <div className={styles["searchNoticeActions"]}>
                      <button
                        className={styles["secondaryButton"]}
                        disabled={isBusy}
                        onClick={handlePartialRetry}
                        type="button"
                      >
                        {t("search.partialRetry")}
                      </button>
                      <span className={styles["searchNoticeMeta"]}>
                        {t("search.partialRetryRemaining", {
                          count: partialPageStatus.retriesRemaining,
                        })}
                      </span>
                    </div>
                  ) : (
                    <p className={styles["searchNoticeMeta"]}>
                      {t("search.partialRetryLimitReached")}
                    </p>
                  )}
                </div>
              ) : null}

              <div className={styles["pagination"]}>
                <label className={styles["pageSizeSelect"]}>
                  <span>{t("search.pageSize")}</span>
                  <select onChange={handlePageSizeChange} value={search.limit}>
                    {PAGE_SIZE_OPTIONS.map((pageSize) => (
                      <option key={pageSize} value={pageSize}>
                        {pageSize}
                      </option>
                    ))}
                  </select>
                </label>
                <button
                  className={styles["secondaryButton"]}
                  disabled={search.page <= 1 || isBusy}
                  onClick={() => handlePageChange(search.page - 1)}
                  type="button"
                >
                  {t("search.previousPage")}
                </button>
                <span>{t("search.page", { page: search.page })}</span>
                <button
                  className={styles["secondaryButton"]}
                  disabled={!result?.hasNextPage || isBusy}
                  onClick={() => handlePageChange(search.page + 1)}
                  type="button"
                >
                  {t("search.nextPage")}
                </button>
              </div>
            </div>
          ) : null}
        </>
      ) : null}
    </section>
  );
}
