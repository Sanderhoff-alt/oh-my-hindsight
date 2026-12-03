"use client";

import Link from "next/link";
import { DropdownMenuItem } from "@/components/ui/dropdown-menu";
import {
  GLOBAL_EXTENSION_PAGES,
  filterEnabledGlobalPages,
  resolveExtensionLabel,
  trimSlashes,
} from "./registry";
import { useEnabledExtensions, useExtensionLocale } from "./runtime";

export function ExtensionHeaderLinks({ variant }: { variant: "desktop" | "mobile" }) {
  const locale = useExtensionLocale();
  const visiblePages = filterEnabledGlobalPages(GLOBAL_EXTENSION_PAGES, useEnabledExtensions());
  if (visiblePages.length === 0) return null;

  return (
    <>
      {visiblePages.map((page) => {
        const Icon = page.icon;
        const label = resolveExtensionLabel(page.label, locale);
        const href = `/ext/${trimSlashes(page.slug)}`;
        return variant === "mobile" ? (
          <DropdownMenuItem key={page.slug} asChild>
            <Link href={href}>
              <Icon className="h-4 w-4 mr-2" />
              {label}
            </Link>
          </DropdownMenuItem>
        ) : (
          <Link
            key={page.slug}
            href={href}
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
