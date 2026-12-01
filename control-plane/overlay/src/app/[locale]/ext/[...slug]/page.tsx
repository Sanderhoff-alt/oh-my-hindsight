"use client";

import { useEffect } from "react";
import { useParams } from "next/navigation";
import { BankSelector } from "@/components/bank-selector";
import { useBank } from "@/lib/bank-context";
import {
  GLOBAL_EXTENSION_PAGES,
  findGlobalExtensionPage,
} from "@/extensions/registry";
import { useEnabledExtensionsState } from "@/extensions/runtime";

/**
 * Seam 5: Generic route rendering compiled GLOBAL_EXTENSION_PAGES gated by OMH_ENABLED_EXTENSIONS.
 */
export default function GlobalExtensionPageRoute() {
  const { setCurrentBank } = useBank();
  const params = useParams<{ slug?: string | string[] }>();

  // Global extension pages are cross-bank views, so clear any active bank
  // selection to hide bank-scoped actions and the Sidebar menu button.
  useEffect(() => {
    setCurrentBank(null);
  }, [setCurrentBank]);
  const rawSlug = params?.slug;
  const slugSegments = Array.isArray(rawSlug) ? rawSlug : rawSlug ? [rawSlug] : [];
  const { enabledExtensions, isLoading } = useEnabledExtensionsState();
  const matched = findGlobalExtensionPage(slugSegments, GLOBAL_EXTENSION_PAGES, enabledExtensions);

  return (
    <div className="h-dvh overflow-hidden bg-background flex flex-col">
      <div className="shrink-0">
        <BankSelector />
      </div>

      <main className="flex-1 min-w-0 overflow-y-auto">
        <div className="p-4 sm:p-6 pb-[max(1rem,env(safe-area-inset-bottom))]">
          <div className="max-w-[1024px] xl:max-w-[1280px] 2xl:max-w-[1440px] mx-auto w-full">
            {matched ? (
              (() => {
                const PageComponent = matched.component;
                return <PageComponent slug={slugSegments} />;
              })()
            ) : isLoading ? (
              <div className="rounded-lg border border-border bg-card p-6 text-sm text-muted-foreground">
                Loading extension page...
              </div>
            ) : (
              <div className="rounded-lg border border-border bg-card p-6 text-sm text-muted-foreground">
                Extension page not found or not enabled in this deployment.
              </div>
            )}
          </div>
        </div>
      </main>
    </div>
  );
}
