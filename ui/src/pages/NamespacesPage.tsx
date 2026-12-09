import { useMemo, useState } from "react";
import { useNavigate } from "react-router";
import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { useNamespaces } from "@/hooks/api";
import { useNamespaceOverview } from "@/hooks/tools";
import { useShell } from "@/stores/shell";
import { cn } from "@/lib/utils";

type SortKey =
  | "name"
  | "status"
  | "failingPods"
  | "warnings"
  | "restarts"
  | "services"
  | "ingresses"
  | "pvcs"
  | "quotas";

type SortOrder = "asc" | "desc";

function SortableHead({
  label,
  colKey,
  activeKey,
  order,
  onSort,
}: {
  label: string;
  colKey: SortKey;
  activeKey: SortKey;
  order: SortOrder;
  onSort: (k: SortKey) => void;
}) {
  const active = activeKey === colKey;
  return (
    <TableHead
      className="cursor-pointer select-none hover:bg-accent/50"
      onClick={() => onSort(colKey)}
    >
      <span className="inline-flex items-center gap-1">
        {label}
        {active ? (
          order === "asc" ? (
            <ArrowUp className="size-3" />
          ) : (
            <ArrowDown className="size-3" />
          )
        ) : (
          <ArrowUpDown className="size-3 opacity-30" />
        )}
      </span>
    </TableHead>
  );
}

/**
 * Per-namespace aggregate view: status, workload health counters, service
 * inventory, quota usage, PVC status. Clicking a row scopes the app to
 * that namespace and opens its pods.
 */
export function NamespacesPage() {
  const navigate = useNavigate();
  const { context, setNamespace } = useShell();
  const { data: nsTable } = useNamespaces(context);

  const [sortKey, setSortKey] = useState<SortKey>("name");
  const [sortOrder, setSortOrder] = useState<SortOrder>("asc");

  const names = useMemo(
    () =>
      (nsTable?.rows ?? [])
        .map((r) => r.name)
        .filter((n): n is string => !!n)
        .sort(),
    [nsTable],
  );
  const { data: overviews } = useNamespaceOverview(context, names);

  const toggleSort = (key: SortKey) => {
    if (sortKey === key) {
      setSortOrder((o) => (o === "asc" ? "desc" : "asc"));
    } else {
      setSortKey(key);
      setSortOrder("asc");
    }
  };

  const sortedOverviews = useMemo(() => {
    const list = [...(overviews ?? [])];
    list.sort((a, b) => {
      let cmp = 0;
      switch (sortKey) {
        case "name":
          cmp = (a.name ?? "").localeCompare(b.name ?? "");
          break;
        case "status":
          cmp = (a.status ?? "").localeCompare(b.status ?? "");
          break;
        case "failingPods":
          cmp = (a.health?.failingPods ?? 0) - (b.health?.failingPods ?? 0);
          break;
        case "warnings":
          cmp = (a.health?.warningEvents ?? 0) - (b.health?.warningEvents ?? 0);
          break;
        case "restarts":
          cmp = (a.health?.recentRestarts ?? 0) - (b.health?.recentRestarts ?? 0);
          break;
        case "services":
          cmp = (a.counts?.services ?? 0) - (b.counts?.services ?? 0);
          break;
        case "ingresses":
          cmp = (a.counts?.ingresses ?? 0) - (b.counts?.ingresses ?? 0);
          break;
        case "pvcs": {
          const aBound = a.pvcCounts?.bound ?? 0;
          const bBound = b.pvcCounts?.bound ?? 0;
          cmp = aBound - bBound;
          if (cmp === 0) {
            cmp = (a.pvcCounts?.total ?? 0) - (b.pvcCounts?.total ?? 0);
          }
          break;
        }
        case "quotas":
          cmp = (a.quotas?.length ?? 0) - (b.quotas?.length ?? 0);
          break;
      }
      return sortOrder === "asc" ? cmp : -cmp;
    });
    return list;
  }, [overviews, sortKey, sortOrder]);

  const pick = (ns: string) => {
    setNamespace(ns);
    navigate(`/k/pods?ns=${ns}`);
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="flex items-center justify-between border-b bg-card px-4 py-2 shrink-0">
        <div className="flex items-center gap-2">
          <h2 className="font-medium">Namespaces</h2>
          <span className="text-xs text-muted-foreground">
            {names.length}
          </span>
        </div>
      </header>
      <div className="flex-1 overflow-auto">
        <Table>
          <TableHeader>
            <TableRow>
              <SortableHead
                label="Name"
                colKey="name"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Status"
                colKey="status"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Failing pods"
                colKey="failingPods"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Warnings"
                colKey="warnings"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Restarts"
                colKey="restarts"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Services"
                colKey="services"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Ingresses"
                colKey="ingresses"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="PVCs"
                colKey="pvcs"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
              <SortableHead
                label="Quotas"
                colKey="quotas"
                activeKey={sortKey}
                order={sortOrder}
                onSort={toggleSort}
              />
            </TableRow>
          </TableHeader>
          <TableBody>
            {sortedOverviews.map((o) => {
              const health = o.health;
              const pvc = o.pvcCounts;
              const bad = (health?.failingPods ?? 0) > 0;
              return (
                <TableRow
                  key={o.name}
                  className="cursor-pointer"
                  onClick={() => o.name && pick(o.name)}
                >
                  <TableCell className="font-medium">{o.name}</TableCell>
                  <TableCell>
                    <span
                      className={cn(
                        o.status === "Active"
                          ? "text-emerald-400"
                          : "text-amber-300",
                      )}
                    >
                      {o.status ?? "—"}
                    </span>
                  </TableCell>
                  <TableCell className={cn(bad && "font-medium text-red-400")}>
                    {health?.failingPods ?? 0}
                  </TableCell>
                  <TableCell
                    className={cn(
                      (health?.warningEvents ?? 0) > 0 && "text-amber-300",
                    )}
                  >
                    {health?.warningEvents ?? 0}
                  </TableCell>
                  <TableCell
                    className={cn(
                      (health?.recentRestarts ?? 0) > 0 && "text-amber-300",
                    )}
                  >
                    {health?.recentRestarts ?? 0}
                  </TableCell>
                  <TableCell>{o.counts?.services ?? 0}</TableCell>
                  <TableCell>{o.counts?.ingresses ?? 0}</TableCell>
                  <TableCell>
                    {pvc ? `${pvc.bound ?? 0}/${pvc.total ?? 0}` : "—"}
                  </TableCell>
                  <TableCell>{o.quotas?.length ?? 0}</TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
        {names.length > 0 && (overviews?.length ?? 0) === 0 && (
          <p className="p-4 text-xs text-muted-foreground">
            Loading namespace overviews…
          </p>
        )}
      </div>
    </div>
  );
}
