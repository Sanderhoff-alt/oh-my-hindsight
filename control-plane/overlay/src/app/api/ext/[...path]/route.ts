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
  if (!rawSegments?.length) return null;
  const decodedSegments: string[] = [];
  for (const segment of rawSegments) {
    if (!segment) return null;
    try {
      const decoded = decodeURIComponent(segment);
      if (
        !decoded ||
        decoded === "." ||
        decoded === ".." ||
        /[/\\\0:]/.test(decoded)
      ) {
        return null;
      }
      decodedSegments.push(decoded);
    } catch {
      return null;
    }
  }
  return decodedSegments;
}

function collectRequestExtraHeaders(request: NextRequest): Record<string, string> {
  const extraHeaders: Record<string, string> = {};
  for (const name of ["content-type", "accept", "last-event-id"]) {
    const val = request.headers.get(name);
    if (val) extraHeaders[name] = val;
  }
  return extraHeaders;
}

function buildPassthroughResponseHeaders(upstream: Response): Headers {
  const responseHeaders = new Headers();
  for (const name of PASSTHROUGH_RESPONSE_HEADERS) {
    const value = upstream.headers.get(name);
    if (value) responseHeaders.set(name, value);
  }
  if ((responseHeaders.get("content-type") || "").includes("text/event-stream")) {
    responseHeaders.set("Cache-Control", "no-cache, no-transform");
  }
  return responseHeaders;
}

async function handleExtProxy(
  request: NextRequest,
  context: { params: Promise<{ path?: string[] }> }
): Promise<Response> {
  const safeSegments = validateAndEncodeSubpath((await context.params).path);
  if (!safeSegments) {
    return NextResponse.json({ error: "Invalid extension proxy path" }, { status: 400 });
  }

  const normalizedSubpath = safeSegments.join("/");
  const allowlist = getAllowedExtProxyPrefixes();
  if (!allowlist.some((prefix) => normalizedSubpath === prefix || normalizedSubpath.startsWith(`${prefix}/`))) {
    return NextResponse.json({ error: "Extension proxy path not allowed" }, { status: 403 });
  }

  const baseDataplane = new URL(DATAPLANE_URL);
  const encodedPath = safeSegments.map(encodeURIComponent).join("/");
  const targetUrl = new URL(`${baseDataplane.origin}${baseDataplane.pathname.replace(/\/+$/, "")}/ext/${encodedPath}`);
  targetUrl.search = request.nextUrl.search;
  if (targetUrl.origin !== baseDataplane.origin) {
    return NextResponse.json({ error: "Invalid upstream target origin" }, { status: 403 });
  }

  const headers = await resolveDataplaneHeaders(collectRequestExtraHeaders(request), { userAgent: USER_AGENT });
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

    const responseHeaders = buildPassthroughResponseHeaders(upstream);
    const isNullBody = [204, 205, 304].includes(upstream.status) || request.method === "HEAD";
    return new NextResponse(isNullBody ? null : upstream.body, {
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

export {
  handleExtProxy as DELETE,
  handleExtProxy as GET,
  handleExtProxy as HEAD,
  handleExtProxy as OPTIONS,
  handleExtProxy as PATCH,
  handleExtProxy as POST,
  handleExtProxy as PUT,
};
