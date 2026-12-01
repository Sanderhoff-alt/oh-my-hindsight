import { NextRequest, NextResponse } from "next/server";
import { DATAPLANE_URL, USER_AGENT, dataplaneFetch, resolveDataplaneHeaders } from "@/lib/hindsight-client";
import { getAllowedExtProxyPrefixes } from "@/extensions/registry";

const PASSTHROUGH_RESPONSE_HEADERS = [
  "content-type",
  "content-disposition",
  "cache-control",
  "etag",
  "last-modified",
  "x-ignored-params",
];

function validateAndEncodeSubpath(rawSegments: string[] | undefined): string[] | null {
  if (!rawSegments || rawSegments.length === 0) return null;

  const decodedSegments: string[] = [];
  for (const segment of rawSegments) {
    if (!segment) return null;
    let decoded: string;
    try {
      decoded = decodeURIComponent(segment);
    } catch {
      return null;
    }
    if (
      !decoded ||
      decoded === "." ||
      decoded === ".." ||
      decoded.includes("/") ||
      decoded.includes("\\") ||
      decoded.includes("\0") ||
      decoded.includes(":")
    ) {
      return null;
    }
    decodedSegments.push(decoded);
  }
  return decodedSegments;
}

function isPrefixAllowed(subpath: string, allowlist: readonly string[]): boolean {
  return allowlist.some((prefix) => subpath === prefix || subpath.startsWith(`${prefix}/`));
}

async function handleExtProxy(
  request: NextRequest,
  context: { params: Promise<{ path?: string[] }> }
): Promise<Response> {
  const { path: rawSegments } = await context.params;
  const safeSegments = validateAndEncodeSubpath(rawSegments);
  if (!safeSegments) {
    return NextResponse.json({ error: "Invalid extension proxy path" }, { status: 400 });
  }

  const normalizedSubpath = safeSegments.join("/");
  const allowlist = getAllowedExtProxyPrefixes();
  if (allowlist.length === 0 || !isPrefixAllowed(normalizedSubpath, allowlist)) {
    return NextResponse.json({ error: "Extension proxy path not allowed" }, { status: 403 });
  }

  const baseDataplane = new URL(DATAPLANE_URL);
  const encodedPath = safeSegments.map((seg) => encodeURIComponent(seg)).join("/");
  const basePathPrefix = baseDataplane.pathname.replace(/\/+$/, "");
  const targetUrl = new URL(`${baseDataplane.origin}${basePathPrefix}/ext/${encodedPath}`);
  targetUrl.search = request.nextUrl.search;

  // Defense-in-depth: guarantee target never leaves the configured dataplane origin.
  if (targetUrl.origin !== baseDataplane.origin) {
    return NextResponse.json({ error: "Invalid upstream target origin" }, { status: 403 });
  }

  const extraHeaders: Record<string, string> = {};
  for (const name of ["content-type", "accept", "last-event-id"]) {
    const val = request.headers.get(name);
    if (val) extraHeaders[name] = val;
  }

  const headers = await resolveDataplaneHeaders(extraHeaders, { userAgent: USER_AGENT });
  const hasBody = request.method !== "GET" && request.method !== "HEAD";

  try {
    const upstream = await dataplaneFetch(targetUrl.toString(), {
      method: request.method,
      headers,
      body: hasBody ? request.body : undefined,
      ...(hasBody ? { duplex: "half" as const } : {}),
      cache: "no-store",
      signal: request.signal,
    } as RequestInit);

    const responseHeaders = new Headers();
    for (const name of PASSTHROUGH_RESPONSE_HEADERS) {
      const value = upstream.headers.get(name);
      if (value) responseHeaders.set(name, value);
    }

    const contentType = responseHeaders.get("content-type") || "";
    if (contentType.includes("text/event-stream")) {
      responseHeaders.set("Cache-Control", "no-cache, no-transform");
    }

    const isNullBodyStatus =
      upstream.status === 204 ||
      upstream.status === 205 ||
      upstream.status === 304 ||
      request.method === "HEAD";

    return new NextResponse(isNullBodyStatus ? null : upstream.body, {
      status: upstream.status,
      headers: responseHeaders,
    });
  } catch (error) {
    return NextResponse.json(
      {
        error: "Failed to reach extension endpoint on Hindsight API",
        details: error instanceof Error ? error.message : String(error),
      },
      { status: 502 }
    );
  }
}

export const GET = handleExtProxy;
export const HEAD = handleExtProxy;
export const POST = handleExtProxy;
export const PUT = handleExtProxy;
export const PATCH = handleExtProxy;
export const DELETE = handleExtProxy;
export const OPTIONS = handleExtProxy;
