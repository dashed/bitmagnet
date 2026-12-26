import { Link, useRouterState } from "@tanstack/react-router";
import type { PropsWithChildren } from "react";
import { useTranslation } from "react-i18next";

import { type EndOfPage, useEndOfPage, useIsTrial, useQuestion } from "../api";
import { useCommandPalette } from "../commands/CommandPaletteProvider";
import { LanguageMenu } from "../components/LanguageMenu";
import { ThemeToggle } from "../components/ThemeToggle";
import styles from "./AppShell.module.css";

function preloadCommandPalette() {
  void import("../commands/CommandPalette");
}

function PaletteIcon() {
  return (
    <svg aria-hidden="true" className={styles["paletteIcon"]} viewBox="0 0 24 24">
      <circle cx="11" cy="11" r="6" />
      <path d="m16 16 4 4" />
    </svg>
  );
}

function NavLink({
  active,
  children,
  to,
}: {
  active: boolean;
  children: string;
  to: "/" | "/dashboard";
}) {
  return (
    <Link
      aria-current={active ? "page" : undefined}
      className={[styles["navLink"], active ? styles["navLinkActive"] : ""]
        .filter(Boolean)
        .join(" ")}
      to={to}
    >
      {children}
    </Link>
  );
}

/** Once and here, since no request of this page can work any more. */
function OutdatedPage({ reason }: { reason: EndOfPage }) {
  const { t } = useTranslation();

  return (
    <div className="route-state" role="alert">
      <h1>{t("outdated.title")}</h1>
      <p>{t(reason === "signed_out" ? "outdated.signedOut" : "outdated.body")}</p>
      <button
        className={styles["reloadButton"]}
        onClick={() => window.location.reload()}
        type="button"
      >
        {t("outdated.reload")}
      </button>
    </div>
  );
}

export function AppShell({ children }: PropsWithChildren) {
  const { open: openCommandPalette } = useCommandPalette();
  const { t } = useTranslation();
  const pathname = useRouterState({ select: (state) => state.location.pathname });
  const endOfPage = useEndOfPage();
  const isTrial = useIsTrial();
  const version = useQuestion("version", null).answer ?? t("app.version");
  const torrentsActive =
    pathname === "/" || pathname === "/torrents" || pathname.startsWith("/torrents/");
  const dashboardActive = pathname === "/dashboard";

  return (
    <div className={styles["root"]}>
      <header className={styles["topBar"]}>
        <Link className={styles["brand"]} to="/">
          <span className={styles["brandName"]}>{t("app.title")}</span>
          <span className={styles["version"]}>{version}</span>
        </Link>

        <nav aria-label="Primary" className={styles["desktopNav"]}>
          <NavLink active={torrentsActive} to="/">
            {t("nav.torrents")}
          </NavLink>
          <NavLink active={dashboardActive} to="/dashboard">
            {t("nav.dashboard")}
          </NavLink>
          <a className={styles["navLink"]} href="/?frontend=angular">
            {t("nav.classicUi")}
          </a>
        </nav>

        <div className={styles["actions"]}>
          {isTrial ? <span className={styles["trial"]}>{t("app.trial")}</span> : null}
          <button
            aria-label={t("palette.open")}
            className={styles["paletteButton"]}
            onClick={openCommandPalette}
            onFocus={preloadCommandPalette}
            onMouseEnter={preloadCommandPalette}
            type="button"
          >
            <PaletteIcon />
            <kbd className={styles["paletteShortcut"]}>⌘K</kbd>
          </button>
          <LanguageMenu />
          <ThemeToggle />
        </div>
      </header>

      <main className={styles["main"]}>
        {endOfPage ? <OutdatedPage reason={endOfPage} /> : children}
      </main>

      <nav aria-label="Primary mobile" className={styles["bottomNav"]}>
        <NavLink active={torrentsActive} to="/">
          {t("nav.torrents")}
        </NavLink>
        <NavLink active={dashboardActive} to="/dashboard">
          {t("nav.dashboard")}
        </NavLink>
      </nav>
    </div>
  );
}
