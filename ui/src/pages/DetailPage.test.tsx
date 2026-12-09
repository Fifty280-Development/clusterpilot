import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router";
import { DetailPage } from "./DetailPage";
import { useShell } from "@/stores/shell";

const DETAIL = {
  context: "minikube",
  kind: "pods",
  kindName: "Pod",
  namespace: "default",
  name: "web-1",
  uid: "u1",
  overview: [
    { key: "status", label: "Status", value: { display: "Running" } },
    { key: "node", label: "Node", value: { display: "minikube" } },
  ],
  yaml: "apiVersion: v1\nkind: Pod\n",
  metadata: {
    labels: { app: "web", "app.kubernetes.io/instance": "web-release" },
    annotations: {
      "team/owner": "core",
      "kubectl.kubernetes.io/last-applied-configuration": '{"apiVersion":"v1","kind":"Pod"}',
    },
    creationTimestamp: "2026-01-01T00:00:00Z",
    ownerReferences: [
      { kind: "ReplicaSet", name: "web-abc", uid: "u9", controller: true },
    ],
  },
  conditions: [
    { type: "Ready", status: "True", reason: "", message: "", lastTransitionTime: "2026-01-01T01:00:00Z" },
    { type: "Initialized", status: "True", reason: "", message: "", lastTransitionTime: "2026-01-01T00:30:00Z" },
  ],
  events: [
    { uid: "e1", type: "Normal", reason: "Started", message: "Started container", count: 1 },
    { uid: "e2", type: "Warning", reason: "BackOff", message: "Back-off restarting", count: 3 },
  ],
};

function renderDetail() {
  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={qc}>
      <MemoryRouter initialEntries={["/r/pods/default/web-1"]}>
        <Routes>
          <Route path="/r/:kind/:namespace/:name" element={<DetailPage />} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe("DetailPage", () => {
  beforeEach(() => {
    useShell.setState({ context: "minikube", namespace: null, globalFilter: "" });
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = input instanceof Request ? input.url : String(input);
        if (url.includes("/detail"))
          return Promise.resolve(
            new Response(JSON.stringify(DETAIL), { status: 200 }),
          );
        if (url.includes("/kinds") && !url.includes("/table"))
          return Promise.resolve(
            new Response(
              JSON.stringify([
                { kind: "pods", kindName: "Pod", namespaced: true },
                {
                  kind: "replicasets",
                  kindName: "ReplicaSet",
                  namespaced: true,
                },
              ]),
              { status: 200 },
            ),
          );
        return Promise.resolve(new Response("{}", { status: 404 }));
      }),
    );
  });

  afterEach(() => vi.unstubAllGlobals());

  it("renders the sticky header with name/kind/namespace", async () => {
    renderDetail();
    expect(await screen.findByText("web-1")).toBeInTheDocument();
    expect(screen.getByText("Pod")).toBeInTheDocument();
    expect(screen.getByText("default")).toBeInTheDocument();
  });

  it("renders overview fields, labels, conditions and events", async () => {
    renderDetail();
    await screen.findByText("web-1");

    expect(screen.getByText("Running")).toBeInTheDocument();
    expect(screen.getByText("minikube")).toBeInTheDocument();
    expect(screen.getByText("app=web")).toBeInTheDocument();
    expect(screen.getByText("Ready")).toBeInTheDocument();
    expect(screen.getByText("Started container")).toBeInTheDocument();
  });

  it("links owner references to the owner's detail view", async () => {
    renderDetail();
    const link = await screen.findByRole("link", {
      name: "ReplicaSet/web-abc",
    });
    expect(link).toHaveAttribute("href", "/r/replicasets/default/web-abc");
  });

  it("colors Warning events amber", async () => {
    renderDetail();
    await screen.findByText("web-1");
    expect(screen.getByText("Warning")).toHaveClass("text-amber-300");
    expect(screen.getByText("Normal")).not.toHaveClass("text-amber-300");
  });

  it("links to owning Helm release and toggles last-applied configuration", async () => {
    renderDetail();
    await screen.findByText("web-1");

    const helmLink = screen.getByRole("link", { name: "Helm (web-release)" });
    expect(helmLink).toHaveAttribute("href", "/helm/default/web-release");

    expect(
      screen.queryByRole("button", { name: "Hide Last Applied Configuration" }),
    ).not.toBeInTheDocument();
    const toggleBtn = screen.getByRole("button", {
      name: "Show Last Applied Configuration",
    });
    await userEvent.click(toggleBtn);
    expect(
      screen.getByRole("button", { name: "Hide Last Applied Configuration" }),
    ).toBeInTheDocument();
  });
});
