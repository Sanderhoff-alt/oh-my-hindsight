"use client";

import Link from "next/link";
import { DropdownMenuItem } from "@/components/ui/dropdown-menu";
import {
  GLOBAL_EXTENSION_PAGES,
  filterEnabledGlobalPages,
  resolveExtensionLabel,
} from "./registry";
import { useEnabledExtensions } from "./runtime";

interface ExtensionHeaderLinksProps {
  variant: "desktop" | "mobile";
}

function currentDocumentLocale(): string {
  if (typeof document !== "undefined" && document.documentElement?.lang) {
    return document.documentElement.lang;
  }
  return "en";
}

/**
 * Seam 5: Renders active GLOBAL_EXTENSION_PAGES entries in the top navigation bar and mobile menu.
 */
export function ExtensionHeaderLinks({ variant }: ExtensionHeaderLinksProps) {
  const locale = currentDocumentLocale();
  const enabledExtensions = useEnabledExtensions();
  const visiblePages = filterEnabledGlobalPages(GLOBAL_EXTENSION_PAGES, enabledExtensions);

  if (visiblePages.length === 0) {
    return null;
  }

  if (variant === "mobile") {
    return (
      <>
        {visiblePages.map((page) => {
          const Icon = page.icon;
          const label = resolveExtensionLabel(page.label, locale);
          const slug = page.slug.replace(/^\/+|\/+$/g, "");
          return (
            <DropdownMenuItem key={page.slug} asChild>
              <Link href={`/ext/${slug}`}>
                <Icon className="h-4 w-4 mr-2" />
                {label}
              </Link>
            </DropdownMenuItem>
          );
        })}
      </>
    );
  }

  return (
    <>
      {visiblePages.map((page) => {
        const Icon = page.icon;
        const label = resolveExtensionLabel(page.label, locale);
        const slug = page.slug.replace(/^\/+|\/+$/g, "");
        return (
          <Link
            key={page.slug}
            href={`/ext/${slug}`}
            className="flex items-center gap-2 px-3 py-2 rounded-lg hover:bg-accent transition-colors text-muted-foreground hover:text-foreground"
            title={label}
          >
            <Icon className="h-4 w-4" />
            <span className="text-sm font-medium">{label}</span>
          </Link>
        );
      })}
    </>
  );
}
