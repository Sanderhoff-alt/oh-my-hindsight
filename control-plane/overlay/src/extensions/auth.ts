/**
 * Seam 1: Per-request dataplane authorization resolution and fetch interception.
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

export function registerDataplaneTokenResolver(resolver: DataplaneTokenResolver | undefined): void {
  (globalThis as GlobalWithOmh)[OMH_RESOLVER_KEY] = resolver;
}

const trimToken = (raw: string | null | undefined): string | undefined => raw?.trim() || undefined;
const asBearer = (raw: string | null | undefined): string | undefined => {
  const token = trimToken(raw);
  return token ? (token.includes(" ") ? token : `Bearer ${token}`) : undefined;
};

export async function resolveDataplaneAuthHeader(defaultApiKey?: string): Promise<string | undefined> {
  const customResolver = (globalThis as GlobalWithOmh)[OMH_RESOLVER_KEY];
  if (customResolver) {
    const auth = asBearer(await customResolver());
    if (auth) return auth;
  }

  if (DATAPLANE_TOKEN_RESOLVERS.length > 0) {
    const enabled = parseEnabledExtensions(process.env.OMH_ENABLED_EXTENSIONS);
    for (const entry of filterEnabledTokenResolvers(DATAPLANE_TOKEN_RESOLVERS, enabled)) {
      const auth = asBearer(await entry.resolver());
      if (auth) return auth;
    }
  }

  try {
    const { headers } = await import("next/headers");
    const reqHeaders = await headers();
    const seamAuth = asBearer(reqHeaders.get("x-omh-dataplane-authorization"));
    if (seamAuth) return seamAuth;
    const reqAuth = trimToken(reqHeaders.get("authorization"));
    if (reqAuth) return reqAuth;
  } catch {
    // Outside a Next.js request context (standalone unit tests / build time).
  }

  const fallbackKey = trimToken(defaultApiKey ?? process.env.HINDSIGHT_CP_DATAPLANE_API_KEY);
  return fallbackKey ? `Bearer ${fallbackKey}` : undefined;
}

export async function resolveDataplaneHeaders(
  extra?: Record<string, string>,
  config?: { defaultApiKey?: string; userAgent?: string }
): Promise<Record<string, string>> {
  const headers: Record<string, string> = {
    ...(config?.userAgent ? { "User-Agent": config.userAgent } : {}),
    ...extra,
  };
  if (!Object.keys(headers).some((k) => k.toLowerCase() === "authorization")) {
    const authHeader = await resolveDataplaneAuthHeader(config?.defaultApiKey);
    if (authHeader) headers["Authorization"] = authHeader;
  }
  return headers;
}

function isDataplaneTarget(rawUrl: string, dataplaneUrl: string): boolean {
  try {
    const base = new URL(dataplaneUrl);
    const target = new URL(rawUrl);
    if (target.origin !== base.origin) return false;
    const basePath = base.pathname.replace(/\/+$/, "");
    return !basePath || target.pathname === basePath || target.pathname.startsWith(`${basePath}/`);
  } catch {
    return false;
  }
}

function extractRequestUrl(input: RequestInfo | URL): string {
  if (typeof input === "string") return input;
  return input instanceof URL ? input.toString() : input.url;
}

function mergeDataplaneRequestHeaders(
  baseHeaders: HeadersInit | undefined,
  resolvedAuth: string | undefined,
  config: DataplaneAuthConfig
): Headers {
  const defaultKey = trimToken(config.defaultApiKey);
  const defaultBearer = defaultKey ? `Bearer ${defaultKey}` : undefined;
  const merged = new Headers(baseHeaders);

  if (!merged.has("user-agent") && config.userAgent) {
    merged.set("User-Agent", config.userAgent);
  }
  const existingAuth = merged.get("authorization") ?? undefined;
  if (resolvedAuth && (!existingAuth || existingAuth === defaultBearer)) {
    merged.set("Authorization", resolvedAuth);
  }
  return merged;
}

async function injectRequestAuth(
  input: RequestInfo | URL,
  init: RequestInit | undefined,
  config: DataplaneAuthConfig
): Promise<[RequestInfo | URL, RequestInit | undefined]> {
  if (!isDataplaneTarget(extractRequestUrl(input), config.dataplaneUrl)) {
    return [input, init];
  }

  const resolvedAuth = await resolveDataplaneAuthHeader(config.defaultApiKey);
  const baseHeaders = init?.headers ?? (input instanceof Request ? input.headers : undefined);
  const merged = mergeDataplaneRequestHeaders(baseHeaders, resolvedAuth, config);

  return input instanceof Request && !init?.headers
    ? [new Request(input, { headers: merged }), init]
    : [input, { ...init, headers: merged }];
}

export function createDataplaneFetch(config: DataplaneAuthConfig): typeof fetch {
  return async function dataplaneFetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
    const g = globalThis as GlobalWithOmh;
    const baseFetch = globalThis.fetch === g[OMH_INTERCEPTOR_FN] && g[OMH_BASE_FETCH] ? g[OMH_BASE_FETCH] : globalThis.fetch;
    const [patchedInput, patchedInit] = await injectRequestAuth(input, init, config);
    return baseFetch(patchedInput, patchedInit);
  };
}

export function installDataplaneFetchInterceptor(config: DataplaneAuthConfig): void {
  const g = globalThis as GlobalWithOmh;
  const current = globalThis.fetch;
  if (!current || current === g[OMH_INTERCEPTOR_FN]) return;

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
