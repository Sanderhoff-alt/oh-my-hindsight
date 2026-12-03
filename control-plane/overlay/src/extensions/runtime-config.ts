/**
 * Pure, Edge-safe runtime configuration helpers for OMH_ENABLED_EXTENSIONS.
 */

export function parseEnabledExtensions(raw: string | undefined): string[] {
  if (!raw?.trim()) return [];
  return Array.from(new Set(raw.split(",").map((part) => part.trim()).filter(Boolean)));
}

export function isExtensionEnabled(
  extensionId: string,
  enabledExtensions: readonly string[]
): boolean {
  return enabledExtensions.includes(extensionId);
}

export function filterByEnabledExtensions<T extends { extensionId: string }>(
  entries: readonly T[],
  enabledExtensions: readonly string[]
): T[] {
  return entries.filter((entry) => isExtensionEnabled(entry.extensionId, enabledExtensions));
}
