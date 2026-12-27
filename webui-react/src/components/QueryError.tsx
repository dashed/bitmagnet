import { Alert } from "@mantine/core";
import { useTranslation } from "react-i18next";

import { ApiError } from "../api";
import styles from "./QueryError.module.css";

type QueryErrorProps = {
  error: unknown;
  onRetry?: () => void;
};

function getErrorMessage(error: unknown) {
  if (error instanceof Error) {
    return error.message;
  }

  if (typeof error === "string") {
    return error;
  }

  return null;
}

export function QueryError({ error, onRetry }: QueryErrorProps) {
  const { t } = useTranslation();
  // For example, the server has too much to do at the moment.
  const isTemporary = error instanceof ApiError && error.temporary;
  const title = t(isTemporary ? "error.temporary" : "error.title");
  const message = getErrorMessage(error) ?? title;

  return (
    <Alert color={isTemporary ? "yellow" : "red"} radius="sm" title={title} variant="light">
      <div className={styles["content"]}>
        <p>{message}</p>
        {onRetry ? (
          <button className={styles["retryButton"]} onClick={onRetry} type="button">
            {t("error.retry")}
          </button>
        ) : null}
      </div>
    </Alert>
  );
}
