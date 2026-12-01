/**
 * Pure, Edge-safe runtime configuration helpers for OMH_ENABLED_EXTENSIONS.
 *
 * Kept free of React/UI imports so Edge middleware and Server Route Handlers can
 * share the exact same OMH_ENABLED_EXTENSIONS parsing rules without pulling UI bundles.
 */

export function parseEnabledExtensions(raw: string | undefined): string[] {
  if (!raw || !raw.trim()) return [];
  const seen = new Set<string>();
  const ordered: string[] = [];
  for (const part of raw.split(",")) {
    const id = part.trim();
    if (id && !seen.has(id)) {
      seen.add(id);
      ordered.push(id);
    }
  }
  return ordered;
}

export function isExtensionEnabled(
  extensionId: string,
  enabledExtensions: readonly string[]
): boolean {
  return enabledExtensions.includes(extensionId);
}
