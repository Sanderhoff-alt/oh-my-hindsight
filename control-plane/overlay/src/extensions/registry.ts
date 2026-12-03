/**
 * Static extension UI and proxy registry with runtime OMH_ENABLED_EXTENSIONS gating.
 */

import type { ComponentType } from "react";
import type { LucideIcon } from "lucide-react";
import { filterByEnabledExtensions, isExtensionEnabled, parseEnabledExtensions } from "./runtime-config";

export { isExtensionEnabled, parseEnabledExtensions };

export interface BankExtensionTab {
  id: `ext-${string}`;
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ bankId: string }>;
  isVisible?: (ctx: { bankId: string }) => boolean;
}

export interface GlobalExtensionPage {
  slug: string;
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ slug: string[] }>;
  isVisible?: () => boolean;
}

export const BANK_EXTENSION_TABS: BankExtensionTab[] = [];
export const GLOBAL_EXTENSION_PAGES: GlobalExtensionPage[] = [];
export const EXTENSION_PROXY_PREFIXES: Record<string, string[]> = {};

export const trimSlashes = (value: string): string => value.replace(/^\/+|\/+$/g, "");

export function resolveExtensionLabel(
  label: string | Record<string, string>,
  locale: string
): string {
  if (typeof label === "string") return label;
  return label[locale] ?? label[locale.split("-")[0]] ?? label.en ?? Object.values(label)[0] ?? "";
}

export function filterEnabledBankTabs(
  tabs: readonly BankExtensionTab[],
  enabledExtensions: readonly string[],
  bankId: string
): BankExtensionTab[] {
  return filterByEnabledExtensions(tabs, enabledExtensions).filter((tab) =>
    tab.isVisible ? tab.isVisible({ bankId }) : true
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
  return filterByEnabledExtensions(pages, enabledExtensions).filter((page) =>
    page.isVisible ? page.isVisible() : true
  );
}

export function findGlobalExtensionPage(
  slugSegments: readonly string[],
  pages: readonly GlobalExtensionPage[],
  enabledExtensions: readonly string[]
): GlobalExtensionPage | undefined {
  const joined = slugSegments.map(trimSlashes).filter(Boolean).join("/");
  if (!joined) return undefined;
  return filterEnabledGlobalPages(pages, enabledExtensions).find((page) => {
    const slug = trimSlashes(page.slug);
    return joined === slug || joined.startsWith(`${slug}/`);
  });
}

function normalizeSafePrefix(raw: string): string | null {
  const cleaned = trimSlashes(raw.trim());
  if (!cleaned) return null;
  return cleaned.split("/").some((s) => !s || s === "." || s === ".." || s.includes("\\") || s.includes(":"))
    ? null
    : cleaned;
}

export function getAllowedExtProxyPrefixes(
  explicitAllowlistEnv: string | undefined = process.env.OMH_EXT_PROXY_ALLOWED_PREFIXES,
  enabledExtensionsEnv: string | undefined = process.env.OMH_ENABLED_EXTENSIONS
): string[] {
  const candidates = [
    ...(explicitAllowlistEnv ? explicitAllowlistEnv.split(",") : []),
    ...parseEnabledExtensions(enabledExtensionsEnv).flatMap((id) => EXTENSION_PROXY_PREFIXES[id] ?? [id]),
  ];
  const allowed = new Set<string>();
  for (const item of candidates) {
    const normalized = normalizeSafePrefix(item);
    if (normalized) allowed.add(normalized);
  }
  return Array.from(allowed);
}
