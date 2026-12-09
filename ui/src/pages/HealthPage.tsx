import { Link } from "react-router";
import { KindCards } from "@/components/KindCards";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { useHealth } from "@/hooks/tools";
import { useShell } from "@/stores/shell";
import { cn } from "@/lib/utils";

const SEVERITY_CLASS: Record<string, string> = {
  critical: "text-red-400",
  warning: "text-amber-300",
};

/** Health findings for the cluster, scoped to the active namespace. */
export function HealthPage() {
  const { context, namespace } = useShell();
  const { data: health } = useHealth(context, namespace ?? undefined);

  const sections = health?.sections ?? [];
  const kinds = health?.kinds ?? [];
  const total = sections.reduce((n, s) => n + (s.items?.length ?? 0), 0);

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">
          Cluster health
          {namespace ? ` — ${namespace}` : ""}
          <span className="ml-2 text-xs font-normal text-muted-foreground">
            {total} finding{total === 1 ? "" : "s"}
          </span>
        </h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        <KindCards kinds={kinds} />
        {sections.length === 0 && (
          <p className="mt-2 text-xs text-muted-foreground">
            No findings — everything healthy.
          </p>
        )}
        {sections.map((sec) => (
          <section key={sec.category} className="mt-4 overflow-hidden rounded-md border border-border">
            <header className="border-b bg-card px-4 py-2 shrink-0">
              <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                {sec.category}
              </h3>
            </header>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-20">Severity</TableHead>
                  <TableHead>Resource</TableHead>
                  <TableHead>Reason</TableHead>
                  <TableHead>Message</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {(sec.items ?? []).map((it, i) => (
                  <TableRow key={`${it.kind}/${it.namespace}/${it.name}/${i}`}>
                    <TableCell
                      className={cn(
                        "font-medium uppercase text-xs",
                        SEVERITY_CLASS[it.severity?.toLowerCase() ?? "info"],
                      )}
                    >
                      {it.severity ?? "?"}
                    </TableCell>
                    <TableCell>
                      {it.kind && it.name ? (
                        <Link
                          to={`/r/${it.kind}/${it.namespace ?? "_all"}/${it.name}`}
                          className="text-sky-400 hover:underline"
                        >
                          {it.kind}/{it.name}
                        </Link>
                      ) : (
                        (it.name ?? "—")
                      )}
                    </TableCell>
                    <TableCell>{it.reason ?? "—"}</TableCell>
                    <TableCell className="max-w-96 truncate">
                      {it.message ?? "—"}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </section>
        ))}
      </div>
    </div>
  );
}
