import { NextRequest } from "next/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const mockRequestHeaders = new Map<string, string>();

vi.mock("next/headers", () => ({
  headers: async () => ({
    get: (name: string) => mockRequestHeaders.get(name.toLowerCase()) ?? null,
  }),
}));

import { DELETE, GET, HEAD, POST } from "@/app/api/ext/[...path]/route";
import { GET as GET_ENABLED } from "@/app/api/ext/route";
import { DATAPLANE_URL } from "@/lib/hindsight-client";

describe("Seam 2: /api/ext/* proxy and enabled extension discovery", () => {
  let fetchSpy: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    mockRequestHeaders.clear();
    fetchSpy = vi.spyOn(globalThis, "fetch");
  });

  afterEach(() => {
    fetchSpy.mockRestore();
    mockRequestHeaders.clear();
    vi.unstubAllEnvs();
  });

  it("returns enabled extension IDs from OMH_ENABLED_EXTENSIONS", async () => {
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "billing, audit , billing");
    const res = await GET_ENABLED();
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ enabledExtensions: ["billing", "audit"] });
  });

  it("rejects traversal and SSRF smuggling paths with 400", async () => {
    vi.stubEnv("OMH_EXT_PROXY_ALLOWED_PREFIXES", "billing");
    for (const segments of [
      [],
      [".."],
      ["billing", "..", "v1", "banks"],
      ["billing", "%2e%2e", "secret"],
      ["billing", "foo%2fbar"],
      ["http://evil.com"],
    ]) {
      const req = new NextRequest("http://localhost:9999/api/ext/test");
      const res = await GET(req, { params: Promise.resolve({ path: segments }) });
      expect(res.status).toBe(400);
      expect(fetchSpy).not.toHaveBeenCalled();
    }
  });

  it("enforces prefix allowlist on segment boundaries (403 when disallowed)", async () => {
    // Empty allowlist / no enabled extensions -> closed by default.
    vi.stubEnv("OMH_EXT_PROXY_ALLOWED_PREFIXES", "");
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "");
    const deniedEmpty = await GET(new NextRequest("http://localhost:9999/api/ext/billing/usage"), {
      params: Promise.resolve({ path: ["billing", "usage"] }),
    });
    expect(deniedEmpty.status).toBe(403);

    // Prefix "bill" must not permit "billing-evil".
    vi.stubEnv("OMH_EXT_PROXY_ALLOWED_PREFIXES", "bill");
    const deniedPartial = await GET(
      new NextRequest("http://localhost:9999/api/ext/billing-evil/leak"),
      { params: Promise.resolve({ path: ["billing-evil", "leak"] }) }
    );
    expect(deniedPartial.status).toBe(403);
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("proxies allowed paths with per-request auth, query params, POST body, and SSE headers", async () => {
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "billing");
    mockRequestHeaders.set("authorization", "Bearer user-ext-jwt");
    mockRequestHeaders.set("cookie", "should_not_forward=1");

    const sseBody = new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('data: {"ok":true}\n\n'));
        controller.close();
      },
    });
    fetchSpy.mockResolvedValueOnce(
      new Response(sseBody, {
        status: 200,
        headers: {
          "content-type": "text/event-stream",
          "x-ignored-params": "extra",
        },
      })
    );

    const postReq = new NextRequest("http://localhost:9999/api/ext/billing/events?limit=5", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        accept: "text/event-stream",
        cookie: "session=secret",
      },
      body: JSON.stringify({ bank_id: "b1" }),
    });

    const res = await POST(postReq, {
      params: Promise.resolve({ path: ["billing", "events"] }),
    });

    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toBe("text/event-stream");
    expect(res.headers.get("cache-control")).toBe("no-cache, no-transform");
    expect(res.headers.get("x-ignored-params")).toBe("extra");
    expect(await res.text()).toContain('data: {"ok":true}');

    const [forwardedUrl, forwardedInit] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(forwardedUrl).toBe(`${DATAPLANE_URL}/ext/billing/events?limit=5`);
    expect(forwardedInit.method).toBe("POST");
    const sentHeaders = new Headers(forwardedInit.headers);
    expect(sentHeaders.get("authorization")).toBe("Bearer user-ext-jwt");
    expect(sentHeaders.has("cookie")).toBe(false);

    // Verify DELETE also routes through handler and 502 maps upstream failure.
    fetchSpy.mockRejectedValueOnce(new Error("connect ECONNREFUSED"));
    const failRes = await DELETE(new NextRequest("http://localhost:9999/api/ext/billing/item", { method: "DELETE" }), {
      params: Promise.resolve({ path: ["billing", "item"] }),
    });
    expect(failRes.status).toBe(502);
  });

  it("handles null-body statuses (204/304) and HEAD requests without throwing", async () => {
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "billing");

    for (const status of [204, 304]) {
      fetchSpy.mockResolvedValueOnce({
        status,
        headers: new Headers({ etag: '"v1"' }),
        body: new ReadableStream(),
      } as unknown as Response);

      const res = await DELETE(
        new NextRequest("http://localhost:9999/api/ext/billing/item", { method: "DELETE" }),
        { params: Promise.resolve({ path: ["billing", "item"] }) }
      );
      expect(res.status).toBe(status);
      expect(res.headers.get("etag")).toBe('"v1"');
      expect(res.body).toBeNull();
    }

    fetchSpy.mockResolvedValueOnce(
      new Response(null, {
        status: 200,
        headers: { "content-type": "application/json" },
      })
    );
    const headRes = await HEAD(
      new NextRequest("http://localhost:9999/api/ext/billing/status", { method: "HEAD" }),
      { params: Promise.resolve({ path: ["billing", "status"] }) }
    );
    expect(headRes.status).toBe(200);
    expect(headRes.body).toBeNull();
    const [, headInit] = fetchSpy.mock.calls.at(-1) as [string, RequestInit];
    expect(headInit.method).toBe("HEAD");
    expect(headInit.body).toBeUndefined();
  });
});
