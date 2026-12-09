import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { useMetrics } from "@/hooks/tools";
import { useShell } from "@/stores/shell";

function fmtMi(bytes?: number) {
  if (bytes == null) return "—";
  return `${(bytes / 1048576).toFixed(0)}Mi`;
}

/** Pod/node usage from metrics-server; degrades to a reason when absent. */
export function MetricsPage() {
  const context = useShell((s) => s.context);
  const { namespace } = useShell();
  const { data: pods } = useMetrics(context, "pods", namespace ?? undefined);
  const { data: nodes } = useMetrics(context, "nodes");

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">Metrics</h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        {pods && pods.available === false && (
          <p className="text-xs text-muted-foreground" data-testid="metrics-unavailable">
            Pod metrics unavailable: {pods.reason ?? "metrics-server absent"}
          </p>
        )}
        <h3 className="mt-2 font-medium">Pods</h3>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Pod</TableHead>
              <TableHead>CPU</TableHead>
              <TableHead>Memory</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {(pods?.items ?? []).map((u) => (
              <TableRow key={`${u.namespace}/${u.name}`}>
                <TableCell>{u.namespace}/{u.name}</TableCell>
                <TableCell>{u.cpuMillicores ?? "—"}m</TableCell>
                <TableCell>{fmtMi(u.memoryBytes)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        <h3 className="mt-4 font-medium">Nodes</h3>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Node</TableHead>
              <TableHead>CPU</TableHead>
              <TableHead>Memory</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {(nodes?.items ?? []).map((u) => (
              <TableRow key={u.name}>
                <TableCell>{u.name}</TableCell>
                <TableCell>{u.cpuMillicores ?? "—"}m</TableCell>
                <TableCell>{fmtMi(u.memoryBytes)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    </div>
  );
}
