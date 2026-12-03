/**
 * Seam 4: Optional Edge-safe middleware hook for multi-tenant / custom auth extensions.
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
  immutableIncomingValue: string | null;
}

export function prepareExtensionMiddlewareRequest(
  request: NextRequest
): SanitizedRequestState | null {
  const incomingValue = request.headers.get(DATAPLANE_AUTH_HEADER);
  if (incomingValue === null) return null;

  const headers = new Headers(request.headers);
  headers.delete(DATAPLANE_AUTH_HEADER);
  let immutableIncomingValue: string | null = null;
  try {
    request.headers.delete(DATAPLANE_AUTH_HEADER);
    if (request.headers.has(DATAPLANE_AUTH_HEADER)) immutableIncomingValue = incomingValue;
  } catch {
    immutableIncomingValue = incomingValue;
  }
  return { headers, immutableIncomingValue };
}

export function finalizeExtensionMiddlewareResponse(
  response: NextResponse,
  sanitized: SanitizedRequestState | null
): NextResponse {
  if (
    !sanitized ||
    (!response.headers.has("x-middleware-next") && !response.headers.has("x-middleware-rewrite"))
  ) {
    return response;
  }

  const requestOverrideHeader = `x-middleware-request-${DATAPLANE_AUTH_HEADER}`;
  if (!response.headers.has("x-middleware-override-headers")) {
    const override = NextResponse.next({ request: { headers: sanitized.headers } });
    response.headers.set(
      "x-middleware-override-headers",
      override.headers.get("x-middleware-override-headers") || DATAPLANE_AUTH_HEADER
    );
    for (const [key, value] of override.headers.entries()) {
      if (key.startsWith("x-middleware-request-")) response.headers.set(key, value);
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
type GlobalWithMiddleware = typeof globalThis & { [HANDLER_KEY]?: ExtensionMiddlewareHandler };

export function registerExtensionMiddleware(handler: ExtensionMiddlewareHandler | undefined): void {
  (globalThis as GlobalWithMiddleware)[HANDLER_KEY] = handler;
}

export async function runExtensionMiddleware(
  request: NextRequest,
  context: ExtensionMiddlewareContext
): Promise<NextResponse | null> {
  const explicitHandler = (globalThis as GlobalWithMiddleware)[HANDLER_KEY];
  if (explicitHandler) {
    return (await explicitHandler(request, context)) ?? null;
  }
  if (EXTENSION_MIDDLEWARES.length === 0) return null;

  const enabled = parseEnabledExtensions(process.env.OMH_ENABLED_EXTENSIONS);
  for (const entry of filterEnabledMiddlewareEntries(EXTENSION_MIDDLEWARES, enabled)) {
    const result = await entry.handler(request, context);
    if (result) return result;
  }
  return null;
}
