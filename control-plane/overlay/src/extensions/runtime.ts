"use client";

import * as nextIntl from "next-intl";
import { useEffect, useState } from "react";
import { withBasePath } from "@/lib/base-path";
import { BANK_EXTENSION_TABS, GLOBAL_EXTENSION_PAGES } from "./registry";

export function useExtensionLocale(): string {
  let resolveLocale: (() => string) | undefined;
  try {
    const candidate = (nextIntl as { useLocale?: () => string }).useLocale;
    if (typeof candidate === "function") resolveLocale = candidate;
  } catch {
    // Fallback to "en" when next-intl is partially mocked in unit tests.
  }
  return resolveLocale ? resolveLocale() : "en";
}

export interface EnabledExtensionsState {
  enabledExtensions: string[];
  isLoading: boolean;
}

export function useEnabledExtensionsState(): EnabledExtensionsState {
  const shouldFetch =
    (BANK_EXTENSION_TABS.length > 0 || GLOBAL_EXTENSION_PAGES.length > 0) &&
    typeof fetch === "function";
  const [state, setState] = useState<{ enabledExtensions: string[]; settled: boolean }>({
    enabledExtensions: [],
    settled: false,
  });

  useEffect(() => {
    if (!shouldFetch) return;
    let active = true;
    fetch(withBasePath("/api/ext"), { cache: "no-store" })
      .then((res) => (res.ok ? res.json() : { enabledExtensions: [] }))
      .then((data: { enabledExtensions?: unknown }) => {
        if (!active) return;
        const enabledExtensions = Array.isArray(data.enabledExtensions)
          ? data.enabledExtensions.filter((x): x is string => typeof x === "string")
          : [];
        setState({ enabledExtensions, settled: true });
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

export function useEnabledExtensions(): string[] {
  return useEnabledExtensionsState().enabledExtensions;
}
