"use client";

import * as nextIntl from "next-intl";
import { useEffect, useState } from "react";
import { withBasePath } from "@/lib/base-path";
import { BANK_EXTENSION_TABS, GLOBAL_EXTENSION_PAGES } from "./registry";

/**
 * Resolve active locale via next-intl's `useLocale` when available (falling back to `"en"`
 * in unit tests that partially mock `next-intl` with only `useTranslations`).
 */
export function useExtensionLocale(): string {
  let resolveLocale: (() => string) | undefined;
  try {
    const candidate = (nextIntl as { useLocale?: () => string }).useLocale;
    if (typeof candidate === "function") {
      resolveLocale = candidate;
    }
  } catch {
    // Unit tests mocking `next-intl` with only `useTranslations` throw on missing export access.
  }
  return resolveLocale ? resolveLocale() : "en";
}

export interface EnabledExtensionsState {
  enabledExtensions: string[];
  isLoading: boolean;
}

/**
 * Fetch runtime-enabled extension IDs and loading state from `/api/ext` when any compiled UI extensions exist.
 */
export function useEnabledExtensionsState(): EnabledExtensionsState {
  const hasCompiledExtensions =
    BANK_EXTENSION_TABS.length > 0 || GLOBAL_EXTENSION_PAGES.length > 0;
  const shouldFetch = hasCompiledExtensions && typeof fetch === "function";
  const [state, setState] = useState<{
    enabledExtensions: string[];
    settled: boolean;
  }>({
    enabledExtensions: [],
    settled: false,
  });

  useEffect(() => {
    if (!shouldFetch) {
      return;
    }
    let active = true;
    fetch(withBasePath("/api/ext"), { cache: "no-store" })
      .then((res) => (res.ok ? res.json() : { enabledExtensions: [] }))
      .then((data: { enabledExtensions?: unknown }) => {
        if (!active) return;
        const list = Array.isArray(data.enabledExtensions)
          ? data.enabledExtensions.filter((x): x is string => typeof x === "string")
          : [];
        setState({ enabledExtensions: list, settled: true });
      })
      .catch(() => {
        if (active) setState({ enabledExtensions: [], settled: true });
      });
    return () => {
      active = false;
    };
  }, [shouldFetch]);

  return {
    enabledExtensions: shouldFetch ? state.enabledExtensions : [],
    isLoading: shouldFetch && !state.settled,
  };
}

/**
 * Convenience hook returning the runtime-enabled extension IDs once loaded.
 */
export function useEnabledExtensions(): string[] {
  return useEnabledExtensionsState().enabledExtensions;
}
