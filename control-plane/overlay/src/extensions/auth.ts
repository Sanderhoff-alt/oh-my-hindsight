/**
 * Seam 1: Per-request dataplane authorization resolution and fetch interception.
 *
 * Resolves per-user / per-tenant credentials on each request without module-scope
 * token caching, falling back to HINDSIGHT_CP_DATAPLANE_API_KEY only when no
 * request-scoped credential is available.
 */

import { parseEnabledExtensions } from "./runtime-config";
import {
  DATAPLANE_TOKEN_RESOLVERS,
  filterEnabledTokenResolvers,
  type DataplaneTokenResolver,
} from "./token-resolvers";

export type { DataplaneTokenResolver };

const OMH_INTERCEPTOR_FN = Symbol.for("omh.interceptorFn");
const OMH_BASE_FETCH = Symbol.for("omh.baseFetch");
const OMH_RESOLVER_KEY = Symbol.for("omh.dataplaneTokenResolver");

type GlobalWithOmh = typeof globalThis & {
  [OMH_RESOLVER_KEY]?: DataplaneTokenResolver;
  [OMH_INTERCEPTOR_FN]?: typeof fetch;
  [OMH_BASE_FETCH]?: typeof fetch;
};

export interface DataplaneAuthConfig {
  dataplaneUrl: string;
  defaultApiKey?: string;
  userAgent: string;
}

/**
 * Register a custom per-request token resolver (e.g. AsyncLocalStorage-backed OIDC/session lookup).
 */
export function registerDataplaneTokenResolver(resolver: DataplaneTokenResolver | undefined): void {
  (globalThis as GlobalWithOmh)[OMH_RESOLVER_KEY] = resolver;
}

function normalizeBearer(raw: string | null | undefined): string | undefined {
  const trimmed = raw?.trim();
  if (!trimmed) return undefined;
  return trimmed;
}

/**
 * Resolve the Authorization header value for the current request, or undefined if unauthenticated.
 */
export async function resolveDataplaneAuthHeader(defaultApiKey?: string): Promise<string | undefined> {
  const customResolver = (globalThis as GlobalWithOmh)[OMH_RESOLVER_KEY];
  if (customResolver) {
    const token = normalizeBearer(await customResolver());
    if (token) {
      return token.includes(" ") ? token : `Bearer ${token}`;
    }
  }

  if (DATAPLANE_TOKEN_RESOLVERS.length > 0) {
    const enabled = parseEnabledExtensions(process.env.OMH_ENABLED_EXTENSIONS);
    for (const entry of filterEnabledTokenResolvers(DATAPLANE_TOKEN_RESOLVERS, enabled)) {
      const token = normalizeBearer(await entry.resolver());
      if (token) {
        return token.includes(" ") ? token : `Bearer ${token}`;
      }
    }
  }

  try {
    const { headers } = await import("next/headers");
    const reqHeaders = await headers();
    const seamAuth = normalizeBearer(reqHeaders.get("x-omh-dataplane-authorization"));
    if (seamAuth) {
      return seamAuth.includes(" ") ? seamAuth : `Bearer ${seamAuth}`;
    }
    const reqAuth = normalizeBearer(reqHeaders.get("authorization"));
    if (reqAuth) {
      return reqAuth;
    }
  } catch {
    // Outside a Next.js request context (e.g. standalone unit tests / build time).
  }

  const fallbackKey = normalizeBearer(defaultApiKey ?? process.env.HINDSIGHT_CP_DATAPLANE_API_KEY);
  return fallbackKey ? `Bearer ${fallbackKey}` : undefined;
}

/**
 * Async equivalent of getDataplaneHeaders() that injects per-request Authorization.
 */
export async function resolveDataplaneHeaders(
  extra?: Record<string, string>,
  config?: { defaultApiKey?: string; userAgent?: string }
): Promise<Record<string, string>> {
  const headers: Record<string, string> = {};
  if (config?.userAgent) {
    headers["User-Agent"] = config.userAgent;
  }
  if (extra) {
    Object.assign(headers, extra);
  }
  const hasExplicitAuth = Object.keys(headers).some((k) => k.toLowerCase() === "authorization");
  if (!hasExplicitAuth) {
    const authHeader = await resolveDataplaneAuthHeader(config?.defaultApiKey);
    if (authHeader) {
      headers["Authorization"] = authHeader;
    }
  }
  return headers;
}

function getUnderlyingFetch(): typeof fetch {
  const g = globalThis as GlobalWithOmh;
  const current = globalThis.fetch;
  if (current === g[OMH_INTERCEPTOR_FN] && g[OMH_BASE_FETCH]) {
    return g[OMH_BASE_FETCH];
  }
  return current;
}

function extractUrlString(input: RequestInfo | URL): string {
  if (typeof input === "string") return input;
  if (input instanceof URL) return input.toString();
  return input.url;
}

function isDataplaneTarget(rawUrl: string, dataplaneUrl: string): boolean {
  try {
    const base = new URL(dataplaneUrl);
    const target = new URL(rawUrl);
    if (target.origin !== base.origin) return false;
    const basePath = base.pathname.replace(/\/+$/, "");
    if (!basePath) return true;
    return target.pathname === basePath || target.pathname.startsWith(`${basePath}/`);
  } catch {
    return false;
  }
}

async function injectRequestAuth(
  input: RequestInfo | URL,
  init: RequestInit | undefined,
  config: DataplaneAuthConfig
): Promise<[RequestInfo | URL, RequestInit | undefined]> {
  const targetUrl = extractUrlString(input);
  if (!isDataplaneTarget(targetUrl, config.dataplaneUrl)) {
    return [input, init];
  }

  const defaultBearer = normalizeBearer(config.defaultApiKey)
    ? `Bearer ${normalizeBearer(config.defaultApiKey)}`
    : undefined;
  const resolvedAuth = await resolveDataplaneAuthHeader(config.defaultApiKey);

  if (input instanceof Request && !init?.headers) {
    const merged = new Headers(input.headers);
    if (!merged.has("user-agent") && config.userAgent) {
      merged.set("User-Agent", config.userAgent);
    }
    const existingAuth = merged.get("authorization") ?? undefined;
    if (resolvedAuth && (!existingAuth || existingAuth === defaultBearer)) {
      merged.set("Authorization", resolvedAuth);
    }
    return [new Request(input, { headers: merged }), init];
  }

  const merged = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
  if (!merged.has("user-agent") && config.userAgent) {
    merged.set("User-Agent", config.userAgent);
  }
  const existingAuth = merged.get("authorization") ?? undefined;
  if (resolvedAuth && (!existingAuth || existingAuth === defaultBearer)) {
    merged.set("Authorization", resolvedAuth);
  }
  return [input, { ...init, headers: merged }];
}

/**
 * Create an async fetch wrapper that resolves per-request Authorization for dataplane calls.
 */
export function createDataplaneFetch(config: DataplaneAuthConfig): typeof fetch {
  return async function dataplaneFetch(
    input: RequestInfo | URL,
    init?: RequestInit
  ): Promise<Response> {
    const baseFetch = getUnderlyingFetch();
    const [patchedInput, patchedInit] = await injectRequestAuth(input, init, config);
    return baseFetch(patchedInput, patchedInit);
  };
}

/**
 * Idempotently wrap globalThis.fetch so direct `fetch(DATAPLANE_URL + ..., { headers: getDataplaneHeaders() })`
 * route handlers also receive per-request Authorization without patching every upstream route file.
 */
export function installDataplaneFetchInterceptor(config: DataplaneAuthConfig): void {
  const g = globalThis as GlobalWithOmh;
  const current = globalThis.fetch;
  if (!current || (g[OMH_INTERCEPTOR_FN] && current === g[OMH_INTERCEPTOR_FN])) {
    return;
  }

  const wrapper: typeof fetch = async function omhDataplaneFetchInterceptor(
    input: RequestInfo | URL,
    init?: RequestInit
  ): Promise<Response> {
    const [patchedInput, patchedInit] = await injectRequestAuth(input, init, config);
    return current(patchedInput, patchedInit);
  };
  g[OMH_INTERCEPTOR_FN] = wrapper;
  g[OMH_BASE_FETCH] = current;
  globalThis.fetch = wrapper;
}
