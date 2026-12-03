import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { sdk } from "@vectorize-io/hindsight-client";

const mockRequestHeaders = new Map<string, string>();
vi.mock("next/headers", () => ({
  headers: async () => ({ get: (name: string) => mockRequestHeaders.get(name.toLowerCase()) ?? null }),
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

  const resetAuthState = () => {
    mockRequestHeaders.clear();
    DATAPLANE_TOKEN_RESOLVERS.length = 0;
    registerDataplaneTokenResolver(undefined);
  };

  beforeEach(() => {
    resetAuthState();
    fetchSpy = vi.spyOn(globalThis, "fetch").mockImplementation(() =>
      Promise.resolve(new Response(JSON.stringify({ status: "healthy" }), { status: 200, headers: { "Content-Type": "application/json" } }))
    );
  });

  afterEach(() => {
    fetchSpy.mockRestore();
    resetAuthState();
    vi.unstubAllEnvs();
  });

  it("forwards per-request Authorization without module-level caching", async () => {
    for (const [token, expected] of [
      ["Bearer user-token-alice", "Bearer user-token-alice"],
      ["Bearer user-token-bob", "Bearer user-token-bob"],
      [null, "Bearer fallback-key"],
    ] as const) {
      if (token) mockRequestHeaders.set("authorization", token);
      else mockRequestHeaders.delete("authorization");
      expect(await resolveDataplaneAuthHeader("fallback-key")).toBe(expected);
    }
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
    expect((fetchSpy.mock.calls[1][0] as Request).headers.get("authorization")).toBe("Bearer tenant-2-token");
  });

  it("supports direct dataplaneFetch and avoids leaking credentials to non-dataplane URLs", async () => {
    mockRequestHeaders.set("authorization", "Bearer tenant-direct-token");
    await dataplaneFetch(`${DATAPLANE_URL}/v1/default/banks`, {
      headers: getDataplaneHeaders({ "Content-Type": "application/json" }),
    });
    const sent = new Headers((fetchSpy.mock.calls[0] as [string, RequestInit])[1].headers);
    expect(sent.get("authorization")).toBe("Bearer tenant-direct-token");
    expect(sent.get("content-type")).toBe("application/json");

    for (const nonDpUrl of ["/api/ext", "https://example.com/webhook"]) {
      await globalThis.fetch(nonDpUrl);
      const init = (fetchSpy.mock.calls.at(-1) as [string, RequestInit | undefined])[1];
      expect(new Headers(init?.headers).get("authorization")).toBeNull();
    }
  });

  it("evaluates DATAPLANE_TOKEN_RESOLVERS gated by OMH_ENABLED_EXTENSIONS", async () => {
    DATAPLANE_TOKEN_RESOLVERS.push({ extensionId: "oidc-auth", resolver: async () => "node-exchanged-token" });
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer fallback-key");
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "oidc-auth");
    expect(await resolveDataplaneAuthHeader("fallback-key")).toBe("Bearer node-exchanged-token");
  });
});
