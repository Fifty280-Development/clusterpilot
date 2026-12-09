import { useMemo, useState } from "react";
import { Link, useParams } from "react-router";
import { FileCode } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { YamlPane } from "@/components/detail/YamlPane";
import { RowActionsMenu } from "@/components/actions/RowActionsMenu";
import { useClusters, useDetail, useKinds } from "@/hooks/api";
import { useShell } from "@/stores/shell";
import { cn } from "@/lib/utils";

function Section({
  title,
  children,
  noPadding,
}: {
  title: string;
  children: React.ReactNode;
  noPadding?: boolean;
}) {
  return (
    <section className="border-b last:border-b-0">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          {title}
        </h2>
      </header>
      <div className={noPadding ? "" : "p-4"}>
        {children}
      </div>
    </section>
  );
}

export function DetailPage() {
  const { kind, namespace, name } = useParams<{
    kind: string;
    namespace: string;
    name: string;
  }>();
  const context = useShell((s) => s.context);
  const [yamlOpen, setYamlOpen] = useState(false);
  const [showLastApplied, setShowLastApplied] = useState(false);
  const ns = namespace === "_all" ? undefined : namespace;
  const { data: d, isLoading, error, refetch } = useDetail(context, kind, ns, name);
  const { data: clusters } = useClusters();
  const { data: kinds } = useKinds(context);
  const protection = clusters?.find((c) => c.context === context)?.protection;

  // kindName → plural kind, for owner-reference links.
  const plural = useMemo(() => {
    const m = new Map<string, string>();
    for (const k of kinds ?? []) {
      if (k.kind) {
        m.set(k.kind, k.kind);
        if (k.kindName) m.set(k.kindName, k.kind);
      }
    }
    return m;
  }, [kinds]);

  if (isLoading)
    return <div className="p-4 text-sm text-muted-foreground">Loading…</div>;
  if (error || !d)
    return (
      <div className="p-4 text-sm text-destructive">
        Failed to load {name}.
      </div>
    );

  return (
    <div className="flex h-full">
      <div className="min-w-0 flex-1 overflow-auto">
        <header className="sticky top-0 z-10 border-b bg-card px-4 py-2">
          <div className="flex items-center gap-3">
            <div className="min-w-0">
              <div className="flex items-baseline gap-2">
                <h1 className="truncate text-base font-semibold">{d.name}</h1>
                <span className="text-xs uppercase tracking-wide text-muted-foreground">
                  {d.kindName ?? d.kind}
                </span>
              </div>
              {d.namespace && (
                <span className="text-xs text-muted-foreground">
                  {d.namespace}
                </span>
              )}
            </div>
            <div className="ml-auto flex items-center gap-1">
              {context && kind && name && (
                <RowActionsMenu
                  context={context}
                  target={{ kind, namespace: ns, name }}
                  protection={protection}
                  labels={d.metadata?.labels}
                  annotations={d.metadata?.annotations}
                  onDone={() => refetch()}
                />
              )}
              <Button
                variant={yamlOpen ? "secondary" : "outline"}
                size="sm"
                onClick={() => setYamlOpen((o) => !o)}
              >
                <FileCode className="size-3.5" />
                YAML
              </Button>
            </div>
          </div>
        </header>

        <div className="text-sm">
          {d.overview && d.overview.length > 0 && (
            <Section title="Overview">
              <dl className="grid grid-cols-[10rem_1fr] gap-y-1">
                {d.overview.map((f) => (
                  <div key={f.key} className="contents">
                    <dt className="text-muted-foreground">{f.label ?? f.key}</dt>
                    <dd>{f.value?.display ?? "—"}</dd>
                  </div>
                ))}
              </dl>
            </Section>
          )}

          <Section title="Metadata">
            {d.metadata?.creationTimestamp && (
              <p className="mb-2 text-xs text-muted-foreground">
                Created {d.metadata.creationTimestamp}
              </p>
            )}
            {d.metadata?.labels && Object.keys(d.metadata.labels).length > 0 && (
              <div className="mb-1 flex flex-wrap gap-1">
                {Object.entries(d.metadata.labels).map(([k, v]) => (
                  <span
                    key={k}
                    className="rounded bg-secondary px-1.5 py-0.5 text-xs"
                  >
                    {k}={v}
                  </span>
                ))}
              </div>
            )}
            {d.metadata?.annotations &&
              Object.keys(d.metadata.annotations).length > 0 && (
                <div className="flex flex-wrap gap-1">
                  {Object.entries(d.metadata.annotations).map(([k, v]) => (
                    <span
                      key={k}
                      title={`${k}=${v}`}
                      className="max-w-72 truncate rounded border px-1.5 py-0.5 text-xs text-muted-foreground"
                    >
                      {k}={v}
                    </span>
                  ))}
                </div>
              )}
            {d.metadata?.ownerReferences &&
              d.metadata.ownerReferences.length > 0 && (
                <p className="mt-2 text-xs text-muted-foreground">
                  Owner:{" "}
                  {d.metadata.ownerReferences.map((o, i) => {
                    const pk = o.kind ? plural.get(o.kind) : undefined;
                    return (
                      <span key={`${o.uid ?? o.name ?? i}`}>
                        {i > 0 && ", "}
                        {pk && o.name ? (
                          <Link
                            to={`/r/${pk}/${ns ?? "_all"}/${o.name}`}
                            className="text-sky-400 hover:underline"
                          >
                            {o.kind}/{o.name}
                          </Link>
                        ) : (
                          `${o.kind}/${o.name}`
                        )}
                      </span>
                    );
                  })}
                </p>
              )}
            {(() => {
              const helmRelease =
                d.metadata?.labels?.["app.kubernetes.io/instance"] ||
                d.metadata?.labels?.["release"];
              const targetNs = ns ?? d.namespace;
              return helmRelease && targetNs ? (
                <div className="mt-2 flex items-center gap-1.5 text-xs text-muted-foreground">
                  <span>Managed by:</span>
                  <Link
                    to={`/helm/${targetNs}/${helmRelease}`}
                    className="inline-flex items-center gap-1 rounded bg-sky-500/10 px-1.5 py-0.5 text-sky-400 border border-sky-500/20 hover:underline"
                  >
                    Helm ({helmRelease})
                  </Link>
                </div>
              ) : null;
            })()}
            {(() => {
              const lastApplied =
                d.metadata?.annotations?.[
                  "kubectl.kubernetes.io/last-applied-configuration"
                ];
              return lastApplied ? (
                <div className="mt-2">
                  <button
                    type="button"
                    className="text-xs text-sky-400 hover:underline"
                    onClick={() => setShowLastApplied((s) => !s)}
                  >
                    {showLastApplied
                      ? "Hide Last Applied Configuration"
                      : "Show Last Applied Configuration"}
                  </button>
                  {showLastApplied && (
                    <pre className="mt-1 max-h-60 overflow-auto rounded border bg-muted/40 p-2 font-mono text-[11px]">
                      {lastApplied}
                    </pre>
                  )}
                </div>
              ) : null;
            })()}
          </Section>

          {d.conditions && d.conditions.length > 0 && (
            <Section title="Conditions" noPadding>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Type</TableHead>
                    <TableHead>Status</TableHead>
                    <TableHead>Reason</TableHead>
                    <TableHead>Message</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {d.conditions.map((c) => (
                    <TableRow key={c.type}>
                      <TableCell>{c.type}</TableCell>
                      <TableCell
                        className={cn(
                          c.status === "True" ? "text-emerald-400" : "text-red-400",
                        )}
                      >
                        {c.status}
                      </TableCell>
                      <TableCell>{c.reason || "—"}</TableCell>
                      <TableCell className="max-w-96 truncate">
                        {c.message || "—"}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </Section>
          )}

          {d.events && d.events.length > 0 && (
            <Section title="Events" noPadding>
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Type</TableHead>
                    <TableHead>Reason</TableHead>
                    <TableHead>Message</TableHead>
                    <TableHead>Count</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {d.events.map((e) => (
                    <TableRow key={e.uid}>
                      <TableCell
                        className={cn(
                          e.type === "Warning" && "text-amber-300",
                        )}
                      >
                        {e.type}
                      </TableCell>
                      <TableCell>{e.reason}</TableCell>
                      <TableCell className="max-w-96 truncate">
                        {e.message}
                      </TableCell>
                      <TableCell>{e.count}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </Section>
          )}
        </div>
      </div>

      {yamlOpen && d.yaml && (
        <div className="w-1/2 min-w-80">
          <YamlPane
            context={context!}
            kind={kind!}
            namespace={ns ?? ""}
            name={name!}
            yaml={d.yaml}
            onSaved={() => refetch()}
          />
        </div>
      )}
    </div>
  );
}
