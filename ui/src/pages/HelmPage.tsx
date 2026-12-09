import { useState } from "react";
import { Link, useParams } from "react-router";
import { useQueryClient } from "@tanstack/react-query";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { apiRequest } from "@/api/raw";
import {
  useHelmAvailability,
  useHelmOp,
  useHelmRelease,
  useHelmReleases,
  useHelmResources,
} from "@/hooks/tools";
import { useShell } from "@/stores/shell";
import { toast } from "@/stores/toast";
import { cn } from "@/lib/utils";
import type { components } from "@/api/schema";

type HelmOpStatus = components["schemas"]["HelmOpStatus"];

type Op = "install" | "upgrade" | "rollback" | "uninstall";

async function runOp(ctx: string, op: Op, body: Record<string, unknown>) {
  const res = await apiRequest("POST", `/api/clusters/{ctx}/helm/${op}`, ctx, {}, body);
  const data = res.data as
    | (HelmOpStatus & { opId?: string; error?: string; message?: string })
    | undefined;
  if (!res.ok) {
    const errorMsg =
      res.error || data?.message || data?.error || `Request failed (${res.status})`;
    toast({
      title: `Helm ${op} failed`,
      description: errorMsg,
      variant: "error",
    });
    return null;
  }
  const id = data?.opId ?? data?.id ?? null;
  toast({
    title: `Helm ${op} started`,
    description: body.name ? `Release: ${String(body.name)}` : undefined,
  });
  return id;
}

export function HelmPage() {
  const { context, namespace } = useShell();
  const qc = useQueryClient();
  const {
    data: releases,
    isLoading,
    isError,
    error,
    refetch,
  } = useHelmReleases(context, namespace ?? undefined);
  const { data: availability } = useHelmAvailability(context);
  const [opId, setOpId] = useState<string | null>(null);
  const { data: op } = useHelmOp(context, opId);

  const doOp = async (o: Op, body: Record<string, unknown>) => {
    if (!context) return;
    setOpId(await runOp(context, o, body));
    qc.invalidateQueries({ queryKey: ["helm", context] });
  };

  const [form, setForm] = useState({
    name: "",
    namespace: "",
    chart: "",
    values: "",
  });

  if (!context) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-3 p-8 text-sm">
        <p className="font-medium text-muted-foreground">No cluster connected</p>
        <p className="max-w-md text-center text-xs text-muted-foreground">
          Select a cluster context from the top bar or connect to a cluster to view Helm releases.
        </p>
        <Link to="/connect">
          <Button variant="outline" size="sm">
            Connect a cluster
          </Button>
        </Link>
      </div>
    );
  }

  const isHelmCliAvailable = availability?.available ?? true;

  return (
    <div className="flex h-full flex-col overflow-auto">
      <header className="flex flex-wrap items-center gap-2 border-b bg-card px-4 py-2 text-sm font-medium shrink-0">
        <span>Helm releases</span>
        {namespace && (
          <span className="text-xs font-normal text-muted-foreground">
            in {namespace}
          </span>
        )}
        {availability && !availability.available && (
          <span
            className="rounded border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 text-xs font-normal text-amber-500"
            title="Helm binary not resolved on server PATH or ~/.clusterpilot/bin — install/upgrade operations disabled"
          >
            Helm CLI unavailable (read-only)
          </span>
        )}
        <Input
          value={form.name}
          onChange={(e) => setForm({ ...form, name: e.target.value })}
          placeholder="release"
          className="h-7 w-28"
          aria-label="release"
        />
        <Input
          value={form.namespace}
          onChange={(e) => setForm({ ...form, namespace: e.target.value })}
          placeholder={namespace || "namespace"}
          className="h-7 w-28"
          aria-label="namespace"
        />
        <Input
          value={form.chart}
          onChange={(e) => setForm({ ...form, chart: e.target.value })}
          placeholder="chart"
          className="h-7 w-36"
          aria-label="chart"
        />
        <Input
          value={form.values}
          onChange={(e) => setForm({ ...form, values: e.target.value })}
          placeholder="values (yaml, optional)"
          className="h-7 w-44"
          aria-label="values"
        />
        <Button
          size="sm"
          variant="outline"
          disabled={!form.name || !form.chart || !isHelmCliAvailable}
          title={
            !isHelmCliAvailable
              ? "Helm CLI unavailable on server"
              : !form.name || !form.chart
                ? "Enter release name and chart"
                : undefined
          }
          onClick={() =>
            doOp("install", {
              name: form.name,
              namespace: form.namespace || namespace || "default",
              chart: form.chart,
              ...(form.values ? { values: form.values } : {}),
            })
          }
        >
          Install
        </Button>
        {op && (
          <span className="text-xs text-muted-foreground" data-testid="op-status">
            op {op.op}: {op.state}
            {op.progress ? ` — ${op.progress}` : ""}
          </span>
        )}
      </header>

      {isError && (
        <div className="m-4 flex items-center justify-between rounded-md border border-destructive/50 bg-destructive/10 p-3 text-sm text-destructive">
          <div>
            <p className="font-medium">Failed to load Helm releases</p>
            <p className="text-xs text-muted-foreground">
              {error instanceof Error
                ? error.message
                : typeof error === "object" && error && "error" in error
                  ? String((error as { error: unknown }).error)
                  : "An error occurred while fetching releases."}
            </p>
          </div>
          <Button size="sm" variant="outline" onClick={() => refetch()}>
            Retry
          </Button>
        </div>
      )}

      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Namespace</TableHead>
            <TableHead>Chart</TableHead>
            <TableHead>Rev</TableHead>
            <TableHead>Status</TableHead>
            <TableHead />
          </TableRow>
        </TableHeader>
        <TableBody>
          {isLoading && (
            <TableRow>
              <TableCell colSpan={6} className="py-8 text-center text-sm text-muted-foreground">
                Loading Helm releases…
              </TableCell>
            </TableRow>
          )}
          {!isLoading && !isError && (releases ?? []).length === 0 && (
            <TableRow>
              <TableCell colSpan={6} className="py-8 text-center text-sm text-muted-foreground">
                No Helm releases found on cluster <strong>{context}</strong>
                {namespace ? ` in namespace ${namespace}` : ""}.
              </TableCell>
            </TableRow>
          )}
          {!isLoading &&
            !isError &&
            (releases ?? []).map((r) => (
              <TableRow key={`${r.namespace}/${r.name}`}>
                <TableCell>
                  <Link
                    to={`/helm/${r.namespace}/${r.name}`}
                    className="text-sky-400 hover:underline"
                  >
                    {r.name}
                  </Link>
                </TableCell>
                <TableCell>{r.namespace}</TableCell>
                <TableCell>
                  {r.chart}-{r.chartVersion}
                </TableCell>
                <TableCell>{r.revision}</TableCell>
                <TableCell>{r.status}</TableCell>
                <TableCell>
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={!isHelmCliAvailable}
                    title={
                      !isHelmCliAvailable ? "Helm CLI unavailable on server" : undefined
                    }
                    onClick={() =>
                      doOp("uninstall", { name: r.name, namespace: r.namespace })
                    }
                  >
                    Uninstall
                  </Button>
                </TableCell>
              </TableRow>
            ))}
        </TableBody>
      </Table>
    </div>
  );
}

export function HelmDetailPage() {
  const { namespace, name } = useParams<{ namespace: string; name: string }>();
  const context = useShell((s) => s.context);
  const {
    data: d,
    isLoading,
    isError,
    error,
    refetch,
  } = useHelmRelease(context, namespace, name);
  const { data: resList, isLoading: resLoading } = useHelmResources(context, namespace, name);
  const { data: availability } = useHelmAvailability(context);
  const qc = useQueryClient();
  const [opId, setOpId] = useState<string | null>(null);
  const { data: op } = useHelmOp(context, opId);
  const [revision, setRevision] = useState("");
  const [upgradeChart, setUpgradeChart] = useState("");

  const doOp = async (o: Op, body: Record<string, unknown>) => {
    if (!context) return;
    setOpId(await runOp(context, o, body));
    qc.invalidateQueries({ queryKey: ["helm", context] });
  };

  if (!context) {
    return (
      <div className="p-4 text-sm text-muted-foreground">
        No cluster context selected.
      </div>
    );
  }
  if (isLoading) {
    return (
      <div className="p-4 text-sm text-muted-foreground">Loading release details…</div>
    );
  }
  if (isError || !d) {
    return (
      <div className="p-4 text-sm text-destructive">
        Failed to load release {namespace}/{name}:{" "}
        {error instanceof Error
          ? error.message
          : typeof error === "object" && error && "error" in error
            ? String((error as { error: unknown }).error)
            : "Release not found."}
        <Button variant="outline" size="sm" className="ml-2" onClick={() => refetch()}>
          Retry
        </Button>
      </div>
    );
  }

  const isHelmCliAvailable = availability?.available ?? true;
  const r = d.release;
  const resources = Array.isArray(resList) ? resList : [];

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="flex items-center justify-between border-b bg-card px-4 py-2 shrink-0">
        <div className="flex items-center gap-2">
          <Link to="/helm" className="text-xs text-sky-400 hover:underline">
            &larr; Releases
          </Link>
          <h2 className="font-medium">
            {r?.namespace}/{r?.name} — {r?.chart}-{r?.chartVersion}
          </h2>
          {availability && !availability.available && (
            <span
              className="rounded border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 text-xs text-amber-500"
              title="Helm binary not resolved on server — upgrade/rollback disabled"
            >
              Read-only
            </span>
          )}
        </div>
      </header>
      <div className="flex-1 overflow-auto p-4">
        {op && (
          <p className="mb-2 text-xs text-muted-foreground" data-testid="op-status">
            op {op.op}: {op.state}
            {op.progress ? ` — ${op.progress}` : ""}
          </p>
        )}
        <div className="mb-3 flex flex-wrap gap-2">
          <Input
            value={upgradeChart}
            onChange={(e) => setUpgradeChart(e.target.value)}
            placeholder="chart (upgrade)"
            className="h-7 w-36"
            aria-label="upgrade chart"
          />
          <Button
            size="sm"
            variant="outline"
            disabled={!isHelmCliAvailable}
            title={!isHelmCliAvailable ? "Helm CLI unavailable on server" : undefined}
            onClick={() =>
              doOp("upgrade", {
                name,
                namespace,
                chart: upgradeChart || r?.chart,
              })
            }
          >
            Upgrade
          </Button>
          <Input
            value={revision}
            onChange={(e) => setRevision(e.target.value)}
            placeholder="revision"
            className="h-7 w-24"
            aria-label="revision"
          />
          <Button
            size="sm"
            variant="outline"
            disabled={!revision || !isHelmCliAvailable}
            title={!isHelmCliAvailable ? "Helm CLI unavailable on server" : undefined}
            onClick={() =>
              doOp("rollback", {
                name,
                namespace,
                revision: Number(revision),
              })
            }
          >
            Rollback
          </Button>
        </div>
        <section className="mb-4 overflow-hidden rounded-md border border-border">
          <header className="flex items-center justify-between border-b bg-card px-4 py-2 shrink-0">
            <div className="flex items-center gap-2">
              <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                Resources
              </h3>
              <span className="text-xs text-muted-foreground">
                {resList?.length ?? 0}
              </span>
            </div>
          </header>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Kind</TableHead>
                <TableHead>Name</TableHead>
                <TableHead>Namespace</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Age</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {resLoading && (
                <TableRow>
                  <TableCell colSpan={5} className="py-4 text-center text-xs text-muted-foreground">
                    Loading constituent resources…
                  </TableCell>
                </TableRow>
              )}
              {!resLoading && resources.length === 0 && (
                <TableRow>
                  <TableCell colSpan={5} className="py-4 text-center text-xs text-muted-foreground">
                    No resources found for this release.
                  </TableCell>
                </TableRow>
              )}
              {resources.map((res) => (
                <TableRow key={`${res.kind}/${res.namespace}/${res.name}`}>
                  <TableCell className="font-medium text-xs uppercase tracking-wide text-muted-foreground">
                    {res.kind}
                  </TableCell>
                  <TableCell>
                    <Link
                      to={`/r/${res.pluralKind}/${res.namespace}/${res.name}`}
                      className="font-medium text-sky-400 hover:underline"
                    >
                      {res.name}
                    </Link>
                  </TableCell>
                  <TableCell>{res.namespace}</TableCell>
                  <TableCell>
                    <span
                      className={cn(
                        "rounded px-1.5 py-0.5 text-xs font-medium",
                        res.ready
                          ? "bg-emerald-500/10 text-emerald-400 border border-emerald-500/20"
                          : "bg-red-500/10 text-red-400 border border-red-500/20",
                      )}
                    >
                      {res.status}
                    </span>
                  </TableCell>
                  <TableCell className="text-xs text-muted-foreground">
                    {res.age ? new Date(res.age).toLocaleString() : "—"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </section>

        <section className="mb-4 overflow-hidden rounded-md border border-border">
          <header className="border-b bg-card px-4 py-2 shrink-0">
            <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
              History
            </h3>
          </header>
          <div className="p-4 space-y-1">
            {(d.history ?? []).map((h) => (
              <p key={h.revision} className="text-xs">
                r{h.revision} — {h.status} — {h.updated}
              </p>
            ))}
          </div>
        </section>

        <section className="mb-4 overflow-hidden rounded-md border border-border">
          <header className="border-b bg-card px-4 py-2 shrink-0">
            <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
              Values
            </h3>
          </header>
          <div className="p-4">
            <pre className="text-xs font-mono overflow-auto">{d.values ?? "—"}</pre>
          </div>
        </section>
      </div>
    </div>
  );
}
