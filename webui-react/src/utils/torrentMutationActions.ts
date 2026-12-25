import type { Changes, ContentLookup } from "../api";

export const TAG_SUGGEST_DEBOUNCE_MS = 300;

export type TagMutationKind = Changes["changeTags"]["change"];

export function getErrorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

export function normalizeTagName(tagName: string) {
  return tagName
    .toLowerCase()
    .replaceAll(/[^a-z0-9-]/g, "-")
    .replace(/^-+/, "")
    .replaceAll(/-+/g, "-")
    .replace(/-+$/, "");
}

export function addTagName(tags: readonly string[], tagName: string) {
  const normalized = normalizeTagName(tagName);

  if (!normalized || tags.includes(normalized)) {
    return [...tags];
  }

  return [...tags, normalized];
}

export function removeTagName(tags: readonly string[], tagName: string) {
  return tags.filter((tag) => tag !== tagName);
}

export function getSubmittedTags(tags: readonly string[], draftTagName: string) {
  return addTagName(tags, draftTagName);
}

export function canSubmitTagMutation(
  kind: TagMutationKind,
  infoHashCount: number,
  tagNames: readonly string[],
  draftTagName: string,
  isPending: boolean,
) {
  if (infoHashCount === 0 || isPending) {
    return false;
  }

  if (kind === "set") {
    return true;
  }

  return getSubmittedTags(tagNames, draftTagName).length > 0;
}

export function getNextSuggestionIndex(
  currentIndex: number,
  suggestionCount: number,
  direction: "down" | "up",
) {
  if (suggestionCount <= 0) {
    return -1;
  }

  if (direction === "down") {
    return currentIndex < suggestionCount - 1 ? currentIndex + 1 : 0;
  }

  return currentIndex > 0 ? currentIndex - 1 : suggestionCount - 1;
}

export function canConfirmDelete(infoHashCount: number, acknowledged: boolean, isPending: boolean) {
  return infoHashCount > 0 && acknowledged && !isPending;
}

/** Two checkboxes for one choice: whoever wants the APIs also wants what is here already. */
export function getNextLookup(
  current: ContentLookup,
  checkbox: "apis" | "local",
  checked: boolean,
): ContentLookup {
  if (checkbox === "apis") {
    return checked ? "apis" : current === "apis" ? "local" : current;
  }

  return !checked ? "none" : current === "none" ? "local" : current;
}
