/**
 * Static extension UI and proxy registry with runtime OMH_ENABLED_EXTENSIONS gating.
 *
 * Extension UI packages register independent BankExtensionTab / GlobalExtensionPage
 * descriptors here without importing one another. Visibility is evaluated at runtime
 * from OMH_ENABLED_EXTENSIONS so a single unified image supports arbitrary combinations.
 */

import type { ComponentType } from "react";
import type { LucideIcon } from "lucide-react";

export interface BankExtensionTab {
  id: `ext-${string}`;
  /** Matches the package id in OMH_ENABLED_EXTENSIONS for atomic gating. */
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ bankId: string }>;
  isVisible?: (ctx: { bankId: string }) => boolean;
}

export interface GlobalExtensionPage {
  /** Route path under /ext/<slug> (e.g. "billing" or "admin/quotas"). */
  slug: string;
  /** Matches the package id in OMH_ENABLED_EXTENSIONS for atomic gating. */
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ slug: string[] }>;
  isVisible?: () => boolean;
}

/**
 * Compiled-in bank extension tabs (Seam 3). Concrete extension overlays populate this array.
 */
export const BANK_EXTENSION_TABS: BankExtensionTab[] = [];

/**
 * Compiled-in global extension pages (Seam 5). Concrete extension overlays populate this array.
 */
export const GLOBAL_EXTENSION_PAGES: GlobalExtensionPage[] = [];

/**
 * Optional map of extensionId -> allowed `/api/ext/<prefix>` subpaths forwarded to the dataplane.
 * Defaults to `[extensionId]` when an extension is enabled in OMH_ENABLED_EXTENSIONS.
 */
export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = {};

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

export function resolveExtensionLabel(
  label: string | Record<string, string>,
  locale: string
): string {
  if (typeof label === "string") return label;
  const baseLocale = locale.split("-")[0];
  return (
    label[locale] ??
    label[baseLocale] ??
    label.en ??
    Object.values(label)[0] ??
    ""
  );
}

export function filterEnabledBankTabs(
  tabs: readonly BankExtensionTab[],
  enabledExtensions: readonly string[],
  bankId: string
): BankExtensionTab[] {
  return tabs.filter(
    (tab) =>
      isExtensionEnabled(tab.extensionId, enabledExtensions) &&
      (tab.isVisible ? tab.isVisible({ bankId }) : true)
  );
}

export function findBankExtensionTab(
  tabId: string,
  tabs: readonly BankExtensionTab[],
  enabledExtensions: readonly string[],
  bankId: string
): BankExtensionTab | undefined {
  return filterEnabledBankTabs(tabs, enabledExtensions, bankId).find((tab) => tab.id === tabId);
}

export function filterEnabledGlobalPages(
  pages: readonly GlobalExtensionPage[],
  enabledExtensions: readonly string[]
): GlobalExtensionPage[] {
  return pages.filter(
    (page) =>
      isExtensionEnabled(page.extensionId, enabledExtensions) &&
      (page.isVisible ? page.isVisible() : true)
  );
}

export function findGlobalExtensionPage(
  slugSegments: readonly string[],
  pages: readonly GlobalExtensionPage[],
  enabledExtensions: readonly string[]
): GlobalExtensionPage | undefined {
  const joined = slugSegments.map((s) => s.replace(/^\/+|\/+$/g, "")).filter(Boolean).join("/");
  if (!joined) return undefined;
  return filterEnabledGlobalPages(pages, enabledExtensions).find((page) => {
    const normalizedSlug = page.slug.replace(/^\/+|\/+$/g, "");
    return joined === normalizedSlug || joined.startsWith(`${normalizedSlug}/`);
  });
}

function normalizeSafePrefix(raw: string): string | null {
  const cleaned = raw.trim().replace(/^\/+|\/+$/g, "");
  if (!cleaned) return null;
  const segments = cleaned.split("/");
  if (
    segments.some(
      (s) => !s || s === "." || s === ".." || s.includes("\\") || s.includes(":")
    )
  ) {
    return null;
  }
  return cleaned;
}

/**
 * Compute allowed `/api/ext/<prefix>` paths from OMH_EXT_PROXY_ALLOWED_PREFIXES and active OMH_ENABLED_EXTENSIONS.
 */
export function getAllowedExtProxyPrefixes(
  explicitAllowlistEnv: string | undefined = process.env.OMH_EXT_PROXY_ALLOWED_PREFIXES,
  enabledExtensionsEnv: string | undefined = process.env.OMH_ENABLED_EXTENSIONS
): string[] {
  const allowed = new Set<string>();

  if (explicitAllowlistEnv) {
    for (const part of explicitAllowlistEnv.split(",")) {
      const normalized = normalizeSafePrefix(part);
      if (normalized) allowed.add(normalized);
    }
  }

  for (const extId of parseEnabledExtensions(enabledExtensionsEnv)) {
    const configured = EXTENSION_PROXY_PREFIXES[extId] ?? [extId];
    for (const prefix of configured) {
      const normalized = normalizeSafePrefix(prefix);
      if (normalized) allowed.add(normalized);
    }
  }

  return Array.from(allowed);
}
