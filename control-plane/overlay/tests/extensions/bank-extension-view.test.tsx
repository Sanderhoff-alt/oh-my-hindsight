// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { CreditCard } from "lucide-react";

let mockSearchParams = new URLSearchParams("view=ext-billing");

vi.mock("next/navigation", () => ({
  useParams: () => ({ bankId: "alpha" }),
  useRouter: () => ({ push: vi.fn() }),
  useSearchParams: () => mockSearchParams,
}));
vi.mock("next-intl", () => ({
  useTranslations: () => {
    const t = ((key: string) => key) as ((key: string) => string) & {
      rich: (key: string) => string;
    };
    t.rich = (key: string) => key;
    return t;
  },
  useLocale: () => "en",
}));
vi.mock("@/lib/features-context", () => ({
  useFeatures: () => ({ features: {} }),
}));
vi.mock("@/lib/bank-context", () => ({
  useBank: () => ({
    currentBank: "alpha",
    currentBankName: "Alpha Bank",
    setCurrentBank: vi.fn(),
    loadBanks: vi.fn(),
  }),
}));
vi.mock("@/lib/api", () => ({
  client: {
    getVersion: () => Promise.resolve({ api_version: "1.3.0" }),
    getBankConfig: () => Promise.resolve({ config: {} }),
  },
}));
vi.mock("@/components/bank-selector", () => ({
  BankSelector: () => <div data-testid="bank-selector" />,
}));
vi.mock("@/components/sidebar", () => ({
  Sidebar: ({ currentTab }: { currentTab: string }) => (
    <div data-testid="sidebar" data-current-tab={currentTab} />
  ),
}));
vi.mock("@/components/ui/spinner", () => ({
  Spinner: () => <div data-testid="ext-loading-spinner" />,
}));
vi.mock("@/components/llm-health-dialog", () => ({
  LlmHealthDialog: () => null,
}));
vi.mock("@/components/data-view", () => ({ DataView: () => null }));
vi.mock("@/components/documents-view", () => ({ DocumentsView: () => null }));
vi.mock("@/components/entities-view", () => ({ EntitiesView: () => null }));
vi.mock("@/components/pages-view", () => ({ PagesView: () => null }));
vi.mock("@/components/home-view", () => ({ HomeView: () => null }));
vi.mock("@/components/think-view", () => ({ ThinkView: () => null }));
vi.mock("@/components/search-debug-view", () => ({ SearchDebugView: () => null }));
vi.mock("@/components/bank-profile-view", () => ({ BankProfileView: () => null }));
vi.mock("@/components/bank-config-view", () => ({ BankConfigView: () => null }));
vi.mock("@/components/memory-defense-section", () => ({ MemoryDefenseSection: () => null }));
vi.mock("@/components/bank-stats-view", () => ({ BankStatsView: () => null }));
vi.mock("@/components/bank-operations-view", () => ({ BankOperationsView: () => null }));
vi.mock("@/components/mental-models-view", () => ({ MentalModelsView: () => null }));
vi.mock("@/components/observation-tree-view", () => ({ ObservationTreeView: () => null }));
vi.mock("@/components/webhooks-view", () => ({ WebhooksView: () => null }));
vi.mock("@/components/audit-logs-view", () => ({ AuditLogsView: () => null }));
vi.mock("@/components/llm-requests-view", () => ({ LLMRequestsView: () => null }));

import { BANK_EXTENSION_TABS } from "@/extensions/registry";
import BankPage from "@/app/[locale]/banks/[bankId]/page";

describe("Seam 3: BankPage ext-* view slot", () => {
  beforeEach(() => {
    mockSearchParams = new URLSearchParams("view=ext-billing");
    BANK_EXTENSION_TABS.length = 0;
  });

  afterEach(() => {
    cleanup();
    BANK_EXTENSION_TABS.length = 0;
    vi.unstubAllGlobals();
  });

  it("shows loading spinner before /api/ext resolves, then mounts matched bank extension tab", async () => {
    const BillingView = ({ bankId }: { bankId: string }) => (
      <div data-testid="bank-ext-billing">Billing:{bankId}</div>
    );
    BANK_EXTENSION_TABS.push({
      id: "ext-billing",
      extensionId: "billing",
      label: "Billing",
      icon: CreditCard,
      component: BillingView,
    });

    let resolveFetch!: (res: Response) => void;
    vi.stubGlobal(
      "fetch",
      vi.fn(
        () =>
          new Promise<Response>((resolve) => {
            resolveFetch = resolve;
          })
      )
    );

    render(<BankPage />);

    expect(screen.getByTestId("sidebar").getAttribute("data-current-tab")).toBe("ext-billing");
    expect(screen.getByTestId("ext-loading-spinner")).toBeTruthy();
    expect(
      screen.queryByText("Extension tab not found or not enabled in this deployment.")
    ).toBeNull();

    resolveFetch(
      new Response(JSON.stringify({ enabledExtensions: ["billing"] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      })
    );

    await waitFor(() => {
      expect(screen.getByTestId("bank-ext-billing").textContent).toBe("Billing:alpha");
    });
  });

  it("renders disabled/unknown fallback when extension is disabled or view is unregistered", async () => {
    BANK_EXTENSION_TABS.push({
      id: "ext-billing",
      extensionId: "billing",
      label: "Billing",
      icon: CreditCard,
      component: ({ bankId }: { bankId: string }) => <div>{bankId}</div>,
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(() =>
        Promise.resolve(
          new Response(JSON.stringify({ enabledExtensions: [] }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          })
        )
      )
    );

    render(<BankPage />);

    await waitFor(() => {
      expect(
        screen.getByText("Extension tab not found or not enabled in this deployment.")
      ).toBeTruthy();
    });

    cleanup();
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
    mockSearchParams = new URLSearchParams("view=ext-unknown");
    render(<BankPage />);

    await waitFor(() => {
      expect(
        screen.getByText("Extension tab not found or not enabled in this deployment.")
      ).toBeTruthy();
    });
  });
});
