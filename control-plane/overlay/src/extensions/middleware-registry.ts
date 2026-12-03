/**
 * Edge-safe static registry for Seam 4 extension middleware handlers.
 */

import type { NextRequest, NextResponse } from "next/server";
import { filterByEnabledExtensions } from "./runtime-config";

export interface ExtensionMiddlewareContext {
  appPathname: string;
  intlMiddleware: (request: NextRequest) => NextResponse | Promise<NextResponse>;
}

export type ExtensionMiddlewareHandler = (
  request: NextRequest,
  context: ExtensionMiddlewareContext
) => NextResponse | null | undefined | Promise<NextResponse | null | undefined>;

export interface ExtensionMiddlewareEntry {
  extensionId: string;
  handler: ExtensionMiddlewareHandler;
}

export const EXTENSION_MIDDLEWARES: ExtensionMiddlewareEntry[] = [];

export const filterEnabledMiddlewareEntries = (
  entries: readonly ExtensionMiddlewareEntry[],
  enabledExtensions: readonly string[]
): ExtensionMiddlewareEntry[] => filterByEnabledExtensions(entries, enabledExtensions);
