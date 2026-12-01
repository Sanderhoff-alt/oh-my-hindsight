// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { CreditCard, ShieldCheck } from "lucide-react";
import { NextRequest, NextResponse } from "next/server";

const setCurrentBankMock = vi.fn();

let mockLocale = "en";

vi.mock("next-intl", () => ({
  useTranslations: () => (key: string) => key,
  useLocale: () => mockLocale,
}));
vi.mock("next-intl/middleware", () => ({
  default: () => () => NextResponse.next(),
}));
vi.mock("next/navigation", () => ({
  useParams: () => ({ slug: ["org-billing"] }),
}));
vi.mock("@/lib/bank-context", () => ({
  useBank: () => ({
    currentBank: "alpha",
    currentBankName: "Alpha Bank",
    setCurrentBank: setCurrentBankMock,
  }),
}));
vi.mock("@/components/bank-selector", () => ({
  BankSelector: () => <div data-testid="bank-selector" />,
}));
vi.mock("@/lib/api", () => ({
  client: { getVersion: () => Promise.resolve({ api_version: "1.3.0" }) },
}));

import {
  BANK_EXTENSION_TABS,
  GLOBAL_EXTENSION_PAGES,
  filterEnabledBankTabs,
  filterEnabledGlobalPages,
  findGlobalExtensionPage,
  resolveExtensionLabel,
} from "@/extensions/registry";
import { ExtensionHeaderLinks } from "@/extensions/header-links";
import { EXTENSION_MIDDLEWARES } from "@/extensions/middleware-registry";
import { registerExtensionMiddleware } from "@/extensions/middleware-hook";
import { Sidebar } from "@/components/sidebar";
import GlobalExtensionPageRoute from "@/app/[locale]/ext/[...slug]/page";
import { middleware } from "@/middleware";

describe("Seams 3, 4 & 5: extension registry, slots, and middleware hook", () => {
  beforeEach(() => {
    mockLocale = "en";
    BANK_EXTENSION_TABS.length = 0;
    GLOBAL_EXTENSION_PAGES.length = 0;
    EXTENSION_MIDDLEWARES.length = 0;
    registerExtensionMiddleware(undefined);
    setCurrentBankMock.mockReset();
  });

  afterEach(() => {
    cleanup();
    BANK_EXTENSION_TABS.length = 0;
    GLOBAL_EXTENSION_PAGES.length = 0;
    EXTENSION_MIDDLEWARES.length = 0;
    registerExtensionMiddleware(undefined);
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  });

  it("gates bank tabs and global pages by OMH_ENABLED_EXTENSIONS and isVisible", () => {
    const Dummy = () => <div>ext</div>;
    const tabs = [
      {
        id: "ext-billing" as const,
        extensionId: "billing",
        label: { en: "Billing", "zh-CN": "计费" },
        icon: CreditCard,
        component: Dummy,
      },
      {
        id: "ext-hidden" as const,
        extensionId: "rbac",
        label: "RBAC",
        icon: ShieldCheck,
        component: Dummy,
        isVisible: ({ bankId }: { bankId: string }) => bankId === "vip",
      },
    ];

    expect(filterEnabledBankTabs(tabs, ["billing", "rbac"], "normal").map((t) => t.id)).toEqual([
      "ext-billing",
    ]);
    expect(filterEnabledBankTabs(tabs, ["billing", "rbac"], "vip").map((t) => t.id)).toEqual([
      "ext-billing",
      "ext-hidden",
    ]);
    expect(resolveExtensionLabel(tabs[0].label, "zh-CN")).toBe("计费");
    expect(resolveExtensionLabel(tabs[0].label, "fr")).toBe("Billing");

    const pages = [
      {
        slug: "billing",
        extensionId: "billing",
        label: "Global Billing",
        icon: CreditCard,
        component: Dummy,
      },
    ];
    expect(filterEnabledGlobalPages(pages, [])).toEqual([]);
    expect(findGlobalExtensionPage(["billing", "invoices"], pages, ["billing"])?.slug).toBe(
      "billing"
    );
  });

  it("mounts enabled BANK_EXTENSION_TABS in Sidebar and GLOBAL_EXTENSION_PAGES in header", async () => {
    const DummyBank = () => <div>bank</div>;
    const DummyGlobal = () => <div>global</div>;

    BANK_EXTENSION_TABS.push({
      id: "ext-billing",
      extensionId: "billing",
      label: "Billing",
      icon: CreditCard,
      component: DummyBank,
    });
    GLOBAL_EXTENSION_PAGES.push({
      slug: "org-billing",
      extensionId: "billing",
      label: "Org Billing",
      icon: CreditCard,
      component: DummyGlobal,
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(() =>
        Promise.resolve(
          new Response(JSON.stringify({ enabledExtensions: ["billing"] }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          })
        )
      )
    );

    render(
      <>
        <ExtensionHeaderLinks variant="desktop" />
        <Sidebar currentTab="ext-billing" onTabChange={() => {}} />
      </>
    );

    await waitFor(() => {
      expect(screen.getByRole("link", { name: "Billing" })).toBeTruthy();
      expect(screen.getByRole("link", { name: "Org Billing" }).getAttribute("href")).toBe(
        "/ext/org-billing"
      );
    });
    expect(screen.getByRole("link", { name: "Billing" }).getAttribute("href")).toBe(
      "/banks/alpha?view=ext-billing"
    );
    expect(screen.getByRole("link", { name: "Billing" }).getAttribute("aria-current")).toBe("page");
  });

  it("runs Seam 4 extension middleware hook while keeping upstream 413 guard intact", async () => {
    vi.stubEnv("HINDSIGHT_CP_MAX_UPLOAD_SIZE", "1mb");
    const hook = vi.fn(async (req: NextRequest) => {
      if (req.headers.get("cookie")?.includes("oidc=valid")) {
        const nextHeaders = new Headers(req.headers);
        nextHeaders.set("x-omh-dataplane-authorization", "Bearer oidc-exchanged-jwt");
        return NextResponse.next({ request: { headers: nextHeaders } });
      }
      return NextResponse.json({ error: "OIDC session required" }, { status: 401 });
    });
    registerExtensionMiddleware(hook);

    // Body limit runs before auth hook.
    const oversized = await middleware(
      new NextRequest("http://localhost:9999/api/banks", {
        method: "POST",
        headers: { "content-length": String(2 * 1024 * 1024) },
      })
    );
    expect(oversized.status).toBe(413);
    expect(hook).not.toHaveBeenCalled();

    // Unauthenticated hits Seam 4 extension hook.
    const denied = await middleware(new NextRequest("http://localhost:9999/api/banks"));
    expect(denied.status).toBe(401);

    // Authenticated OIDC session forwards minted dataplane header cleanly.
    const allowed = await middleware(
      new NextRequest("http://localhost:9999/api/banks", {
        headers: { cookie: "oidc=valid" },
      })
    );
    expect(allowed.status).toBe(200);
    expect(allowed.headers.get("x-middleware-request-x-omh-dataplane-authorization")).toBe(
      "Bearer oidc-exchanged-jwt"
    );
  });

  it("strips spoofed inbound x-omh-dataplane-authorization headers across API and page routes", async () => {
    // No Seam 4 extension middleware registered: spoofed header must not reach route handlers.
    const apiRes = await middleware(
      new NextRequest("http://localhost:9999/api/banks", {
        headers: {
          authorization: "Bearer real-gateway-token",
          "x-omh-dataplane-authorization": "Bearer spoofed-token",
        },
      })
    );
    expect(apiRes.status).toBe(200);
    expect(apiRes.headers.get("x-middleware-override-headers")).toContain("authorization");
    expect(apiRes.headers.get("x-middleware-request-authorization")).toBe("Bearer real-gateway-token");
    expect(apiRes.headers.get("x-middleware-request-x-omh-dataplane-authorization")).toBeNull();

    // Seam 4 registered returning pass-through NextResponse.next(): spoofed header stays stripped.
    let seenByHook: string | null = "uncalled";
    registerExtensionMiddleware(async (req) => {
      seenByHook = req.headers.get("x-omh-dataplane-authorization");
      return NextResponse.next({ request: { headers: new Headers(req.headers) } });
    });
    const pageRes = await middleware(
      new NextRequest("http://localhost:9999/dashboard", {
        headers: { "x-omh-dataplane-authorization": "Bearer spoofed-token" },
      })
    );
    expect(pageRes.status).toBe(200);
    expect(seenByHook).toBeNull();
    expect(pageRes.headers.get("x-middleware-request-x-omh-dataplane-authorization")).toBeNull();
  });

  it("clears currentBank on mount and renders matched global extension page", async () => {
    const OrgBillingPage = ({ slug }: { slug: string[] }) => (
      <div data-testid="global-ext-page">Rendered:{slug.join("/")}</div>
    );
    GLOBAL_EXTENSION_PAGES.push({
      slug: "org-billing",
      extensionId: "billing",
      label: "Org Billing",
      icon: CreditCard,
      component: OrgBillingPage,
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(() =>
        Promise.resolve(
          new Response(JSON.stringify({ enabledExtensions: ["billing"] }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          })
        )
      )
    );

    render(<GlobalExtensionPageRoute />);

    await waitFor(() => {
      expect(setCurrentBankMock).toHaveBeenCalledWith(null);
      expect(screen.getByTestId("global-ext-page").textContent).toBe("Rendered:org-billing");
    });
  });

  it("runs EXTENSION_MIDDLEWARES entries gated by OMH_ENABLED_EXTENSIONS", async () => {
    EXTENSION_MIDDLEWARES.push({
      extensionId: "oidc-auth",
      handler: async (req) => {
        if (!req.headers.get("authorization")) {
          return NextResponse.json({ error: "auth required" }, { status: 401 });
        }
        return null;
      },
    });

    // Disabled by default -> middleware registry entry is skipped.
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "");
    const passRes = await middleware(new NextRequest("http://localhost:9999/api/banks"));
    expect(passRes.status).toBe(200);

    // Enabled -> middleware registry entry enforces auth.
    vi.stubEnv("OMH_ENABLED_EXTENSIONS", "oidc-auth");
    const blockedRes = await middleware(new NextRequest("http://localhost:9999/api/banks"));
    expect(blockedRes.status).toBe(401);
  });

  it("shows loading state before /api/ext resolves and resolves localized header labels via useLocale", async () => {
    mockLocale = "zh-CN";
    GLOBAL_EXTENSION_PAGES.push({
      slug: "org-billing",
      extensionId: "billing",
      label: { en: "Org Billing", "zh-CN": "组织账单" },
      icon: CreditCard,
      component: ({ slug }: { slug: string[] }) => <div>{slug.join("/")}</div>,
    });

    const resolvers: Array<(res: Response) => void> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(
        () =>
          new Promise<Response>((resolve) => {
            resolvers.push(resolve);
          })
      )
    );

    render(
      <>
        <ExtensionHeaderLinks variant="desktop" />
        <GlobalExtensionPageRoute />
      </>
    );

    expect(screen.getByText("Loading extension page...")).toBeTruthy();
    expect(screen.queryByText("Extension page not found or not enabled in this deployment.")).toBeNull();

    for (const resolve of resolvers) {
      resolve(
        new Response(JSON.stringify({ enabledExtensions: ["billing"] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        })
      );
    }

    await waitFor(() => {
      expect(screen.getByRole("link", { name: "组织账单" })).toBeTruthy();
      expect(screen.getByText("org-billing")).toBeTruthy();
    });
  });
});
