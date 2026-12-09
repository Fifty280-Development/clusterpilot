import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router";
import { HelmDetailPage, HelmPage } from "./HelmPage";
import { MetricsPage } from "./MetricsPage";
import { ForwardsPage } from "./ForwardsPage";
import { HealthPage } from "./HealthPage";
import { NamespacesPage } from "./NamespacesPage";
import { KubeconfigsPage } from "./KubeconfigsPage";
import { useShell } from "@/stores/shell";

function qc() {
  return new QueryClient({ defaultOptions: { queries: { retry: false } } });
}

function stubFetch(map: Record<string, unknown>) {
  vi.stubGlobal(
    "fetch",
    vi.fn((input: RequestInfo | URL) => {
      const url = input instanceof Request ? input.url : String(input);
      for (const [key, body] of Object.entries(map)) {
        if (url.includes(key))
          return Promise.resolve(
            new Response(JSON.stringify(body), { status: 200 }),
          );
      }
      return Promise.resolve(new Response("[]", { status: 200 }));
    }),
  );
}

function renderAt(el: React.ReactElement, route: string, path: string) {
  return render(
    <QueryClientProvider client={qc()}>
      <MemoryRouter initialEntries={[route]}>
        <Routes>
          <Route path={path} element={el} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  useShell.setState({ context: "minikube", namespace: "default" });
});
afterEach(() => vi.unstubAllGlobals());

describe("HelmPage", () => {
  it("lists releases from the helm endpoint", async () => {
    stubFetch({
      "/helm/releases": [
        {
          name: "nginx",
          namespace: "web",
          chart: "nginx",
          chartVersion: "1.2.3",
          revision: 4,
          status: "deployed",
        },
      ],
    });
    renderAt(<HelmPage />, "/helm", "/helm");
    expect(await screen.findByText("nginx")).toBeInTheDocument();
    expect(screen.getByText("deployed")).toBeInTheDocument();
  });

  it("renders empty state when no releases exist", async () => {
    stubFetch({
      "/helm/releases": [],
    });
    renderAt(<HelmPage />, "/helm", "/helm");
    expect(
      await screen.findByText(/No Helm releases found on cluster/i),
    ).toBeInTheDocument();
  });

  it("renders prompt to connect when context is null", async () => {
    useShell.setState({ context: null });
    renderAt(<HelmPage />, "/helm", "/helm");
    expect(await screen.findByText("No cluster connected")).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Connect a cluster" }),
    ).toBeInTheDocument();
  });

  it("renders availability warning and disables install when Helm CLI is unavailable", async () => {
    stubFetch({
      "/helm/releases": [],
      "/helm/availability": {
        available: false,
        path: null,
        source: null,
        version: null,
      },
    });
    renderAt(<HelmPage />, "/helm", "/helm");
    expect(
      await screen.findByText("Helm CLI unavailable (read-only)"),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Install" })).toBeDisabled();
  });
});

describe("HelmDetailPage", () => {
  it("renders release detail and constituent resources with links", async () => {
    stubFetch({
      "/helm/releases/web/nginx/resources": [
        {
          kind: "Deployment",
          pluralKind: "deployments",
          name: "nginx-deploy",
          namespace: "web",
          apiVersion: "apps/v1",
          status: "Ready",
          ready: true,
          age: "2026-12-09T10:00:00Z",
        },
      ],
      "/helm/releases/web/nginx": {
        release: {
          name: "nginx",
          namespace: "web",
          chart: "nginx",
          chartVersion: "1.2.3",
          revision: 4,
          status: "deployed",
        },
        values: "replicas: 2",
        manifest: "---\\napiVersion: apps/v1\\nkind: Deployment\\nmetadata:\\n  name: nginx-deploy\\n",
        history: [{ revision: 4, status: "deployed", updated: "2026-12-09T10:00:00Z" }],
      },
    });
    renderAt(<HelmDetailPage />, "/helm/web/nginx", "/helm/:namespace/:name");
    expect(await screen.findByText("nginx-deploy")).toBeInTheDocument();
    expect(screen.getByText("Ready")).toBeInTheDocument();
    const link = screen.getByRole("link", { name: "nginx-deploy" });
    expect(link).toHaveAttribute("href", "/r/deployments/web/nginx-deploy");
  });
});

describe("MetricsPage", () => {
  it("renders usage rows and unavailable reason", async () => {
    stubFetch({
      "/metrics/pods": {
        available: false,
        reason: "metrics-server not installed",
        items: [],
      },
      "/metrics/nodes": {
        available: true,
        items: [{ name: "n1", cpuMillicores: 500, memoryBytes: 104857600 }],
      },
    });
    renderAt(<MetricsPage />, "/metrics", "/metrics");
    expect(
      await screen.findByTestId("metrics-unavailable"),
    ).toHaveTextContent("metrics-server not installed");
    expect(await screen.findByText("n1")).toBeInTheDocument();
    expect(screen.getByText("500m")).toBeInTheDocument();
  });
});

describe("ForwardsPage", () => {
  it("lists tunnels and saved forwards", async () => {
    stubFetch({
      "/api/clusters/minikube/portforwards": [
        {
          id: "t1",
          targetKind: "pods",
          namespace: "default",
          name: "web",
          localPort: 8080,
          remotePort: 80,
          state: "RUNNING",
        },
      ],
      "/api/portforwards/saved": [
        {
          name: "web-8080",
          context: "minikube",
          kind: "pods",
          namespace: "default",
          target: "web",
          remotePort: 80,
          localPort: 8080,
        },
      ],
    });
    renderAt(<ForwardsPage />, "/forwards", "/forwards");
    await waitFor(() =>
      expect(screen.getByText("pods/default/web")).toBeInTheDocument(),
    );
    expect(screen.getByText("RUNNING")).toBeInTheDocument();
    expect(screen.getByText(/web-8080/)).toBeInTheDocument();
  });
});

describe("HealthPage", () => {
  it("groups findings by category with severity and resource links", async () => {
    stubFetch({
      "/health": {
        context: "minikube",
        sections: [
          {
            category: "failing-pods",
            items: [
              {
                kind: "pods",
                namespace: "default",
                name: "web-1",
                severity: "error",
                reason: "CrashLoopBackOff",
                message: "back-off restarting",
              },
            ],
          },
        ],
        kinds: [
          {
            kind: "pods",
            total: 10,
            healthy: 8,
            unhealthy: 2,
            eventsByType: { Warning: 3, Normal: 14 },
          },
          {
            kind: "deployments",
            total: 4,
            healthy: 4,
            unhealthy: 0,
            eventsByType: {},
          },
        ],
      },
    });
    renderAt(<HealthPage />, "/health", "/health");
    expect(await screen.findByText("failing-pods")).toBeInTheDocument();
    expect(screen.getByText("CrashLoopBackOff")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "pods/web-1" })).toHaveAttribute(
      "href",
      "/r/pods/default/web-1",
    );

    // Per-kind cards: totals, healthy/unhealthy split, event severities.
    const podsCard = screen.getByRole("link", { name: /8 healthy/ });
    expect(podsCard).toHaveAttribute("href", "/k/pods");
    expect(within(podsCard).getByText("10")).toBeInTheDocument();
    expect(within(podsCard).getByText("8 healthy")).toBeInTheDocument();
    expect(within(podsCard).getByText("2 unhealthy")).toHaveClass("text-red-400");
    expect(within(podsCard).getByText("3 Warning")).toHaveClass("text-amber-300");
    expect(within(podsCard).getByText("14 Normal")).toBeInTheDocument();

    const deployCard = screen.getByRole("link", { name: /deployments/ });
    expect(within(deployCard).getByText("0 unhealthy")).toHaveClass(
      "text-muted-foreground",
    );
  });
});

describe("NamespacesPage", () => {
  it("lists per-namespace health counters and scopes on click", async () => {
    stubFetch({
      "/namespaces/table": { rows: [{ name: "default" }, { name: "apps" }] },
      "/namespaces/overview": [
        {
          name: "apps",
          status: "Active",
          health: { failingPods: 2, warningEvents: 5, recentRestarts: 1 },
          counts: { services: 4, ingresses: 1 },
          pvcCounts: { bound: 3, total: 4 },
          quotas: [{}],
        },
        {
          name: "default",
          status: "Active",
          health: { failingPods: 0, warningEvents: 0, recentRestarts: 0 },
          counts: { services: 1, ingresses: 0 },
        },
      ],
    });
    renderAt(<NamespacesPage />, "/namespaces", "/namespaces");

    const appsRow = (await screen.findByText("apps")).closest("tr")!;
    expect(within(appsRow).getByText("2")).toHaveClass("text-red-400");
    expect(within(appsRow).getByText("5")).toHaveClass("text-amber-300");
    expect(within(appsRow).getByText("3/4")).toBeInTheDocument();

    await userEvent.click(screen.getByText("apps"));
    expect(useShell.getState().namespace).toBe("apps");
  });

  it("sorts rows when clicking column headers", async () => {
    stubFetch({
      "/namespaces/table": { rows: [{ name: "default" }, { name: "apps" }] },
      "/namespaces/overview": [
        {
          name: "apps",
          status: "Active",
          health: { failingPods: 5, warningEvents: 1, recentRestarts: 1 },
          counts: { services: 4, ingresses: 1 },
        },
        {
          name: "default",
          status: "Active",
          health: { failingPods: 1, warningEvents: 10, recentRestarts: 0 },
          counts: { services: 1, ingresses: 0 },
        },
      ],
    });
    renderAt(<NamespacesPage />, "/namespaces", "/namespaces");
    await screen.findByText("apps");

    await userEvent.click(
      screen.getByRole("columnheader", { name: /failing pods/i }),
    );
    let rows = screen.getAllByRole("row");
    expect(within(rows[1]!).getByText("default")).toBeInTheDocument();
    expect(within(rows[2]!).getByText("apps")).toBeInTheDocument();

    await userEvent.click(
      screen.getByRole("columnheader", { name: /failing pods/i }),
    );
    rows = screen.getAllByRole("row");
    expect(within(rows[1]!).getByText("apps")).toBeInTheDocument();
    expect(within(rows[2]!).getByText("default")).toBeInTheDocument();
  });
});

describe("KubeconfigsPage", () => {
  it("lists saved kubeconfigs, uploads, and deletes", async () => {
    const calls: Request[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
        const req = new Request(input, init);
        calls.push(req);
        const url = req.url;
        if (url.includes("/kubeconfigs/saved") && req.method === "DELETE")
          return Promise.resolve(new Response("{}", { status: 200 }));
        if (url.includes("/kubeconfigs/saved") && req.method === "POST")
          return Promise.resolve(
            new Response(JSON.stringify({ name: "staging" }), { status: 201 }),
          );
        if (url.includes("/kubeconfigs/saved"))
          return Promise.resolve(
            new Response(
              JSON.stringify([
                {
                  name: "prod-east",
                  source: "~/configs/prod",
                  contexts: ["prod-e1", "prod-e2"],
                  addedAt: "2026-01-01T00:00:00Z",
                },
              ]),
              { status: 200 },
            ),
          );
        return Promise.resolve(new Response("[]", { status: 200 }));
      }),
    );

    renderAt(<KubeconfigsPage />, "/kubeconfigs", "/kubeconfigs");
    expect(await screen.findByText("prod-east")).toBeInTheDocument();
    expect(screen.getByText("prod-e1, prod-e2")).toBeInTheDocument();

    const file = new File(["apiVersion: v1\nkind: Config"], "staging.yaml");
    await userEvent.upload(
      screen.getByLabelText("kubeconfig file"),
      file,
    );
    await userEvent.click(screen.getByRole("button", { name: /upload/i }));
    await waitFor(() =>
      expect(
        calls.some((r) => r.method === "POST" && r.url.includes("/saved")),
      ).toBe(true),
    );

    await userEvent.click(
      screen.getByRole("button", { name: "delete prod-east" }),
    );
    await waitFor(() =>
      expect(
        calls.some(
          (r) => r.method === "DELETE" && r.url.includes("/saved/prod-east"),
        ),
      ).toBe(true),
    );
  });
});
