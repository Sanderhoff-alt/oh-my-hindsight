/**
 * Edge-safe static registry for Seam 4 extension middleware handlers.
 *
 * Concrete auth/session extensions register entries here without importing React
 * or UI modules, and entries are gated at runtime by OMH_ENABLED_EXTENSIONS.
 */

import type { NextRequest, NextResponse } from "next/server";
import { isExtensionEnabled } from "./runtime-config";

export interface ExtensionMiddlewareContext {
  appPathname: string;
  intlMiddleware: (request: NextRequest) => NextResponse | Promise<NextResponse>;
}

export type ExtensionMiddlewareHandler = (
  request: NextRequest,
  context: ExtensionMiddlewareContext
) => NextResponse | null | undefined | Promise<NextResponse | null | undefined>;

export interface ExtensionMiddlewareEntry {
  /** Matches the package id in OMH_ENABLED_EXTENSIONS for atomic gating. */
  extensionId: string;
  handler: ExtensionMiddlewareHandler;
}

/**
 * Compiled-in Seam 4 middleware entries. Concrete auth extension overlays populate this array.
 */
export const EXTENSION_MIDDLEWARES: ExtensionMiddlewareEntry[] = [];

export function filterEnabledMiddlewareEntries(
  entries: readonly ExtensionMiddlewareEntry[],
  enabledExtensions: readonly string[]
): ExtensionMiddlewareEntry[] {
  return entries.filter((entry) => isExtensionEnabled(entry.extensionId, enabledExtensions));
}
