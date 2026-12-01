import { NextResponse } from "next/server";
import { parseEnabledExtensions } from "@/extensions/runtime-config";

export const dynamic = "force-dynamic";

export async function GET() {
  return NextResponse.json(
    {
      enabledExtensions: parseEnabledExtensions(process.env.OMH_ENABLED_EXTENSIONS),
    },
    {
      status: 200,
      headers: { "Cache-Control": "no-store" },
    }
  );
}
