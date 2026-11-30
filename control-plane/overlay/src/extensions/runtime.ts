"use client";

import { useEffect, useState } from "react";
import { withBasePath } from "@/lib/base-path";
import { BANK_EXTENSION_TABS, GLOBAL_EXTENSION_PAGES } from "./registry";

/**
 * Fetch runtime-enabled extension IDs from `/api/ext` when any compiled UI extensions exist.
 */
export function useEnabledExtensions(): string[] {
  const hasCompiledExtensions =
    BANK_EXTENSION_TABS.length > 0 || GLOBAL_EXTENSION_PAGES.length > 0;
  const [enabled, setEnabled] = useState<string[]>([]);

  useEffect(() => {
    if (!hasCompiledExtensions || typeof fetch !== "function") {
      return;
    }
    let active = true;
    fetch(withBasePath("/api/ext"), { cache: "no-store" })
      .then((res) => (res.ok ? res.json() : { enabledExtensions: [] }))
      .then((data: { enabledExtensions?: unknown }) => {
        if (!active) return;
        if (Array.isArray(data.enabledExtensions)) {
          setEnabled(data.enabledExtensions.filter((x): x is string => typeof x === "string"));
        }
      })
      .catch(() => {
        if (active) setEnabled([]);
      });
    return () => {
      active = false;
    };
  }, [hasCompiledExtensions]);

  return enabled;
}
