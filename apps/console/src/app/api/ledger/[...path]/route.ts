import { type NextRequest, NextResponse } from "next/server";

export const dynamic = "force-dynamic";

function resolveUpstreamBaseUrl(): string {
  const raw =
    process.env.LEDGER_API_URL ||
    process.env.NEXT_PUBLIC_LEDGER_API_URL ||
    "http://localhost:8000";
  return raw.replace(/\/$/, "");
}

async function proxyToLedger(
  req: NextRequest,
  context: { params: Promise<{ path: string[] }> },
): Promise<NextResponse> {
  const { path } = await context.params;
  const joinedPath = path.map((seg) => encodeURIComponent(seg)).join("/");
  const upstreamUrl = `${resolveUpstreamBaseUrl()}/${joinedPath}${req.nextUrl.search}`;

  const headers = new Headers();
  const contentType = req.headers.get("content-type");
  if (contentType) {
    headers.set("Content-Type", contentType);
  }
  const serverApiKey =
    process.env.LEDGER_API_KEY ||
    process.env.API_KEY ||
    req.headers.get("x-api-key") ||
    "";
  if (serverApiKey) {
    headers.set("X-API-Key", serverApiKey);
  }

  const hasBody = req.method !== "GET" && req.method !== "HEAD";
  const bodyBuffer = hasBody ? await req.arrayBuffer() : undefined;

  try {
    const upstreamRes = await fetch(upstreamUrl, {
      method: req.method,
      headers,
      body: bodyBuffer && bodyBuffer.byteLength > 0 ? bodyBuffer : undefined,
      cache: "no-store",
    });

    const respText = await upstreamRes.text();
    const respHeaders = new Headers();
    respHeaders.set(
      "Content-Type",
      upstreamRes.headers.get("content-type") || "application/json",
    );
    return new NextResponse(respText, {
      status: upstreamRes.status,
      headers: respHeaders,
    });
  } catch (err) {
    const detail =
      err instanceof Error ? err.message : "Unable to reach upstream TokenLedger API";
    return NextResponse.json(
      { error: "upstream_unreachable", detail, upstream: resolveUpstreamBaseUrl() },
      { status: 502 },
    );
  }
}

export const GET = proxyToLedger;
export const POST = proxyToLedger;
export const PUT = proxyToLedger;
export const PATCH = proxyToLedger;
export const DELETE = proxyToLedger;
