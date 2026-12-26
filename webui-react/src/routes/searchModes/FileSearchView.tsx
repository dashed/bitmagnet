import type { ChangeEvent, FormEvent } from "react";
import { useEffect, useMemo, useState } from "react";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { useTranslation } from "react-i18next";

import { type FileItem, useQuestion } from "../../api";
import { ListSkeleton } from "../../components/ListSkeleton";
import { QueryError } from "../../components/QueryError";
import { useToast } from "../../components/toast";
import { formatFileSize } from "../../utils/filesize";
import { formatRelativeTime } from "../../utils/relativeTime";
import {
  FILE_ORDER_OPTIONS,
  PAGE_SIZE_OPTIONS,
  getDefaultDescending,
  getFileSearch,
  isFileOrderField,
  parseTorrentSearchParams,
  stringifyTorrentSearchParams,
  updateQuery,
} from "../searchParams";
import type { TorrentSearchState } from "../searchParams";
import searchStyles from "../SearchPage.module.css";
import styles from "./SearchModeViews.module.css";

const EMPTY_FILE_ITEMS: FileItem[] = [];

function fileOptionRequiresQuery(option: (typeof FILE_ORDER_OPTIONS)[number]) {
  return "requiresQuery" in option && option.requiresQuery;
}

function getAppLoadMs() {
  const [nav] = performance.getEntriesByType("navigation") as PerformanceNavigationTiming[];

  if (!nav || nav.loadEventEnd <= 0) {
    return null;
  }

  return Math.round(nav.loadEventEnd - nav.startTime);
}

function getPeerCount(value: number | null | undefined) {
  return value ?? 0;
}

function getTorrentTitle({ torrent }: FileItem) {
  return torrent.title.trim() || torrent.name;
}

export default function FileSearchView() {
  const routeSearch = useSearch({ from: "/" });
  const search = useMemo(() => parseTorrentSearchParams(routeSearch), [routeSearch]);
  const [draftQuery, setDraftQuery] = useState(search.query);
  const navigate = useNavigate({ from: "/" });
  const notify = useToast();
  const { i18n, t } = useTranslation();
  const locale = i18n.resolvedLanguage ?? i18n.language;
  const appLoadMs = useMemo(() => getAppLoadMs(), []);

  useEffect(() => {
    setDraftQuery(search.query);
  }, [search.query]);

  function navigateSearch(nextSearch: TorrentSearchState, replace = true) {
    void navigate({
      replace,
      resetScroll: false,
      search: stringifyTorrentSearchParams(nextSearch),
      to: "/",
    });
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
    navigateSearch(updateQuery(search, draftQuery));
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

  function handleOrderChange(event: ChangeEvent<HTMLSelectElement>) {
    const field = event.target.value;
    const option = FILE_ORDER_OPTIONS.find((candidate) => candidate.field === field);

    if (!option || !isFileOrderField(field) || (fileOptionRequiresQuery(option) && !search.query)) {
      return;
    }

    navigateSearch({
      ...search,
      descending: getDefaultDescending(field),
      order: field,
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

  async function handleCopyMagnet(magnetUri: string) {
    try {
      await navigator.clipboard.writeText(magnetUri);
      notify({ message: t("toast.magnetCopied") });
    } catch {
      notify({ message: t("toast.magnetCopyFailed"), tone: "error" });
    }
  }

  const hasQuery = search.query.trim().length > 0;
  const {
    answer: result,
    error,
    isError,
    isFetching,
    isPending,
    isSuccess,
    refetch,
    tookMs,
  } = useQuestion("searchFiles", getFileSearch(search), { enabled: hasQuery, keepPrevious: true });

  const items = result?.items ?? EMPTY_FILE_ITEMS;
  const hasResults = items.length > 0;
  const isBusy = hasQuery && (isPending || isFetching);
  const selectedOrder = isFileOrderField(search.order) ? search.order : "size";

  return (
    <div className={styles["modeView"]}>
      <form className={searchStyles["searchForm"]} onSubmit={handleSubmit} role="search">
        <label className={searchStyles["label"]} htmlFor="file-search">
          {t("fileSearch.inputLabel")}
        </label>
        <div className={searchStyles["searchControl"]}>
          <input
            autoComplete="off"
            className={searchStyles["input"]}
            id="file-search"
            onChange={handleQueryChange}
            placeholder={t("fileSearch.placeholder")}
            type="search"
            value={draftQuery}
          />
          <button className={searchStyles["submit"]} type="submit">
            {t("search.submit")}
          </button>
        </div>
      </form>

      <section className={styles["sortBar"]} aria-label={t("fileSearch.sort")}>
        <label>
          <span>{t("fileSearch.orderBy")}</span>
          <select onChange={handleOrderChange} value={selectedOrder}>
            {FILE_ORDER_OPTIONS.map((option) => (
              <option
                disabled={fileOptionRequiresQuery(option) && !search.query}
                key={option.field}
                value={option.field}
              >
                {t(`search.ordering.${option.field}`)}
              </option>
            ))}
          </select>
        </label>
        <button
          aria-label={t("search.toggleSortDirection")}
          className={searchStyles["secondaryButton"]}
          onClick={handleDirectionToggle}
          type="button"
        >
          {search.descending ? t("search.descending") : t("search.ascending")}
        </button>
      </section>

      {isPending ? <ListSkeleton ariaLabel={t("fileSearch.loading")} rows={6} /> : null}

      {isError ? <QueryError error={error} onRetry={() => void refetch()} /> : null}

      {isSuccess && result ? (
        <>
          <div className={styles["toolbar"]}>
            <div className={styles["toolbarText"]}>
              <p className={styles["eyebrow"]}>
                {search.query ? search.query : t("fileSearch.browseEyebrow")}
              </p>
              <h2 className={styles["title"]}>
                {result.total.isEstimate
                  ? t("fileSearch.resultsCountEstimate", { count: result.total.count })
                  : t("fileSearch.resultsCount", { count: result.total.count })}
              </h2>
              {tookMs !== undefined ? (
                <p className={styles["latency"]}>
                  {t("search.fetchedIn", { ms: tookMs.toLocaleString(locale) })}
                  {appLoadMs !== null
                    ? " \u00b7 " + t("search.appLoadedIn", { ms: appLoadMs.toLocaleString(locale) })
                    : null}
                </p>
              ) : null}
            </div>
          </div>

          {hasResults ? (
            <ul className={styles["resultList"]}>
              {items.map((item) => {
                const title = getTorrentTitle(item);
                const seeders = getPeerCount(item.torrent.seeders).toLocaleString(locale);
                const leechers = getPeerCount(item.torrent.leechers).toLocaleString(locale);
                const updated = item.torrent.updatedAt
                  ? formatRelativeTime(item.torrent.updatedAt, undefined, locale)
                  : null;
                const lastSeen = item.torrent.dhtLastSeenAt
                  ? formatRelativeTime(item.torrent.dhtLastSeenAt, undefined, locale)
                  : null;

                return (
                  <li className={styles["fileRow"]} key={`${item.infoHash}:${item.index}`}>
                    <div className={styles["fileMain"]}>
                      <div className={styles["fileText"]}>
                        <p className={styles["pathText"]}>{item.path}</p>
                        <Link
                          className={styles["torrentLink"]}
                          params={{ infoHash: item.infoHash }}
                          to="/torrents/$infoHash"
                        >
                          {title}
                        </Link>
                      </div>
                      <div className={styles["fileActions"]}>
                        <span className={styles["badge"]}>
                          {item.extension || t("fileSearch.noExtension")}
                        </span>
                        <button
                          aria-label={t("search.copyMagnetLink", { title })}
                          className={styles["copyButton"]}
                          onClick={() => void handleCopyMagnet(item.torrent.magnetUri)}
                          type="button"
                        >
                          {t("search.copyMagnet")}
                        </button>
                      </div>
                    </div>
                    <p className={styles["metaLine"]}>
                      <span>{formatFileSize(item.size)}</span>
                      <span>{t("fileSearch.peerSummary", { leechers, seeders })}</span>
                      {updated ? <span>{t("fileSearch.updated", { time: updated })}</span> : null}
                      <span>
                        {lastSeen
                          ? t("fileSearch.lastSeen", { time: lastSeen })
                          : t("fileSearch.lastSeenUnknown")}
                      </span>
                    </p>
                  </li>
                );
              })}
            </ul>
          ) : (
            <div className={styles["emptyState"]}>
              {hasQuery ? (
                <>
                  <h2>{t("fileSearch.emptyTitle")}</h2>
                  <p>{t("fileSearch.emptyBody")}</p>
                </>
              ) : (
                <>
                  <h2>{t("fileSearch.startTitle")}</h2>
                  <p>{t("fileSearch.startBody")}</p>
                </>
              )}
            </div>
          )}

          {result.moreMatch && !result.hasNextPage ? (
            <p className={styles["muted"]}>{t("search.moreMatch")}</p>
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
              className={searchStyles["secondaryButton"]}
              disabled={search.page <= 1 || isBusy}
              onClick={() => handlePageChange(search.page - 1)}
              type="button"
            >
              {t("search.previousPage")}
            </button>
            <span>{t("search.page", { page: search.page })}</span>
            <button
              className={searchStyles["secondaryButton"]}
              disabled={!result.hasNextPage || isBusy}
              onClick={() => handlePageChange(search.page + 1)}
              type="button"
            >
              {t("search.nextPage")}
            </button>
          </div>
        </>
      ) : null}
    </div>
  );
}
