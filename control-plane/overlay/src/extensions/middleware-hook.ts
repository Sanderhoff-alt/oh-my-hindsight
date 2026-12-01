/**
 * Seam 4: Optional Edge-safe middleware hook for multi-tenant / custom auth extensions.
 *
 * When registered, runs inside Next.js middleware after the `/api/` body-limit check
 * and before the built-in HINDSIGHT_CP_ACCESS_KEY cookie check and i18n routing.
 */

import { NextResponse, type NextRequest } from "next/server";
import {
  EXTENSION_MIDDLEWARES,
  filterEnabledMiddlewareEntries,
  type ExtensionMiddlewareContext,
  type ExtensionMiddlewareHandler,
} from "./middleware-registry";
import { parseEnabledExtensions } from "./runtime-config";

export type { ExtensionMiddlewareContext, ExtensionMiddlewareHandler };

export const DATAPLANE_AUTH_HEADER = "x-omh-dataplane-authorization";

export interface SanitizedRequestState {
  headers: Headers;
  /** Non-null only if the runtime made `request.headers` immutable to `.delete()`. */
  immutableIncomingValue: string | null;
}

/**
 * Strip untrusted inbound `x-omh-dataplane-authorization` headers before running
 * Seam 4 middleware or passing requests downstream to Route Handlers.
 */
export function prepareExtensionMiddlewareRequest(
  request: NextRequest
): SanitizedRequestState | null {
  const incomingValue = request.headers.get(DATAPLANE_AUTH_HEADER);
  if (incomingValue === null) {
    return null;
  }
  const headers = new Headers(request.headers);
  headers.delete(DATAPLANE_AUTH_HEADER);
  let immutableIncomingValue: string | null = null;
  try {
    request.headers.delete(DATAPLANE_AUTH_HEADER);
    if (request.headers.has(DATAPLANE_AUTH_HEADER)) {
      immutableIncomingValue = incomingValue;
    }
  } catch {
    immutableIncomingValue = incomingValue;
  }
  return { headers, immutableIncomingValue };
}

/**
 * Ensure any stripped `x-omh-dataplane-authorization` header is omitted from
 * Next.js downstream request forwarding unless Seam 4 middleware explicitly set one.
 */
export function finalizeExtensionMiddlewareResponse(
  response: NextResponse,
  sanitized: SanitizedRequestState | null
): NextResponse {
  if (!sanitized) {
    return response;
  }

  const isPassThrough =
    response.headers.has("x-middleware-next") || response.headers.has("x-middleware-rewrite");
  if (!isPassThrough) {
    return response;
  }

  const requestOverrideHeader = `x-middleware-request-${DATAPLANE_AUTH_HEADER}`;
  if (!response.headers.has("x-middleware-override-headers")) {
    const override = NextResponse.next({ request: { headers: sanitized.headers } });
    const overrideList = override.headers.get("x-middleware-override-headers");
    response.headers.set("x-middleware-override-headers", overrideList || DATAPLANE_AUTH_HEADER);
    for (const [key, value] of override.headers.entries()) {
      if (key.startsWith("x-middleware-request-")) {
        response.headers.set(key, value);
      }
    }
    return response;
  }

  if (
    sanitized.immutableIncomingValue !== null &&
    response.headers.get(requestOverrideHeader) === sanitized.immutableIncomingValue
  ) {
    response.headers.delete(requestOverrideHeader);
    const currentOverrides = response.headers.get("x-middleware-override-headers");
    if (currentOverrides) {
      const filtered = currentOverrides
        .split(",")
        .map((k) => k.trim())
        .filter((k) => k.length > 0 && k !== DATAPLANE_AUTH_HEADER);
      response.headers.set("x-middleware-override-headers", filtered.join(","));
    }
  }
  return response;
}

const HANDLER_KEY = Symbol.for("omh.extensionMiddlewareHandler");

type GlobalWithMiddleware = typeof globalThis & {
  [HANDLER_KEY]?: ExtensionMiddlewareHandler;
};

export function registerExtensionMiddleware(handler: ExtensionMiddlewareHandler | undefined): void {
  (globalThis as GlobalWithMiddleware)[HANDLER_KEY] = handler;
}

export async function runExtensionMiddleware(
  request: NextRequest,
  context: ExtensionMiddlewareContext
): Promise<NextResponse | null> {
  const explicitHandler = (globalThis as GlobalWithMiddleware)[HANDLER_KEY];
  if (explicitHandler) {
    const result = await explicitHandler(request, context);
    return result ?? null;
  }

  if (EXTENSION_MIDDLEWARES.length === 0) {
    return null;
  }

  const enabled = parseEnabledExtensions(process.env.OMH_ENABLED_EXTENSIONS);
  const active = filterEnabledMiddlewareEntries(EXTENSION_MIDDLEWARES, enabled);
  for (const entry of active) {
    const result = await entry.handler(request, context);
    if (result) {
      return result;
    }
  }
  return null;
}
