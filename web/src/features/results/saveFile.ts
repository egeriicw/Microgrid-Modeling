export const REVOKE_AFTER_MS = 1000;

/**
 * Hand a downloaded file to the browser's own "save" (the Downloads folder in most browsers). The file is already
 * in memory, so a temporary object URL is used and released right after; the API key is never part of any URL.
 */
export function saveBlob(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.rel = "noopener";
  a.style.display = "none";
  document.body.appendChild(a);
  try {
    a.click();
  } finally {
    a.remove();
    // Released a moment later, not at once: some browsers start reading the URL only after click() returns.
    setTimeout(() => URL.revokeObjectURL(url), REVOKE_AFTER_MS);
  }
}
