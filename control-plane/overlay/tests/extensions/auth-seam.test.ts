import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { sdk } from "@vectorize-io/hindsight-client";

const mockRequestHeaders = new Map<string, string>();

vi.mock("next/headers", () => ({
  headers: async () => ({
    get: (name: string) => mockRequestHeaders.get(name.toLowerCase()) ?? null,
  }),
}));

import {
  registerDataplaneTokenResolver,
  resolveDataplaneAuthHeader,
  resolveDataplaneHeaders,
} from "@/extensions/auth";
import { DATAPLANE_TOKEN_RESOLVERS } from "@/extensions/token-resolvers";
import {
  DATAPLANE_URL,
  USER_AGENT,
  dataplaneFetch,
  getDataplaneHeaders,
  hindsightClient,
  lowLevelClient,
} from "@/lib/hindsight-client";

describe("Seam 1: per-request auth pass-through in hindsight-client", () => {
  let fetchSpy: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    mockRequestHeaders.clear();
    DATAPLANE_TOKEN_RESOLVERS.length = 0;
    registerDataplaneTokenResolver(undefined);
    fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() =>
      Promise.resolve(
        new Response(JSON.stringify({ status: "healthy" }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        })
      )
    );
  });

  afterEach(() => {
    fetchSpy.mockRestore();
    mockRequestHeaders.clear();
    DATAPLANE_TOKEN_RESOLVERS.length = 0;
    registerDataplaneTokenResolver(undefined);
    vi.unstubAllEnvs();
  });

  it("forwards per-request Authorization without module-level caching", async () => {
    mockRequestHeaders.set("authorization", "Bearer user-token-alice");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer user-token-alice");

    mockRequestHeaders.set("authorization", "Bearer user-token-bob");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer user-token-bob");

    mockRequestHeaders.delete("authorization");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer fallback-key");
  });

  it("prefers x-omh-dataplane-authorization over incoming browser Authorization", async () => {
    mockRequestHeaders.set("authorization", "Bearer cookie-or-gateway-jwt");
    mockRequestHeaders.set("x-omh-dataplane-authorization", "Bearer minted-tenant-token");

    const hdrs = await resolveDataplaneHeaders({ Accept: "application/json" }, { userAgent: USER_AGENT });
    expect(hdrs["Authorization"]).toBe("Bearer minted-tenant-token");
    expect(hdrs["User-Agent"]).toBe(USER_AGENT);
  });

  it("forwards per-request Authorization via lowLevelClient and hindsightClient", async () => {
    mockRequestHeaders.set("authorization", "Bearer tenant-1-token");
    await sdk.getVersion({ client: lowLevelClient });

    const req1 = fetchSpy.mock.calls[0][0] as Request;
    expect(req1.url).toBe(`${DATAPLANE_URL}/version`);
    expect(req1.headers.get("authorization")).toBe("Bearer tenant-1-token");
    expect(req1.headers.get("user-agent")).toContain(USER_AGENT);

    mockRequestHeaders.set("authorization", "Bearer tenant-2-token");
    await hindsightClient.getVersion();

    const req2 = fetchSpy.mock.calls[1][0] as Request;
    expect(req2.headers.get("authorization")).toBe("Bearer tenant-2-token");
  });

  it("supports direct dataplaneFetch and intercepts direct fetch(DATAPLANE_URL) calls", async () => {
    mockRequestHeaders.set("authorization", "Bearer tenant-direct-token");
    await dataplaneFetch(`${DATAPLANE_URL}/v1/default/banks`, {
      headers: getDataplaneHeaders({ "Content-Type": "application/json" }),
    });

    const [, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    const sent = new Headers(init.headers);
    expect(sent.get("authorization")).toBe("Bearer tenant-direct-token");
    expect(sent.get("content-type")).toBe("application/json");

    // Non-dataplane absolute URLs and relative URLs must not receive dataplane credentials.
    await globalThis.fetch("/api/ext");
    const [, relInit] = fetchSpy.mock.calls[1] as [string, RequestInit | undefined];
    expect(new Headers(relInit?.headers).get("authorization")).toBeNull();

    await globalThis.fetch("https://example.com/webhook");
    const [, extInit] = fetchSpy.mock.calls[2] as [string, RequestInit | undefined];
    expect(new Headers(extInit?.headers).get("authorization")).toBeNull();
  });

  it("evaluates DATAPLANE_TOKEN_RESOLVERS gated by OMH_ENABLED_EXTENSIONS", async () => {
    DATAPLANE_TOKEN_RESOLVERS.push({
      extensionId: "oidc-auth",
      resolver: async () => "node-exchanged-token",
    });

    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer fallback-key");

    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "oidc-auth");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer node-exchanged-token");
  });
});
