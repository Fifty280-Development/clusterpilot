import { useMemo, useState } from "react";
import { useNavigate } from "react-router";
import {
  columnFilteringFeature,
  columnVisibilityFeature,
  createColumnHelper,
  createFilteredRowModel,
  createSortedRowModel,
  flexRender,
  globalFilteringFeature,
  rowSortingFeature,
  sortFn_basic,
  tableFeatures,
  useTable,
  type ColumnDef as TableColumnDef,
} from "@tanstack/react-table";
import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { cn } from "@/lib/utils";
import { RowActionsMenu } from "@/components/actions/RowActionsMenu";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Button } from "@/components/ui/button";
import { useClusters } from "@/hooks/api";
import { usePrefs } from "@/stores/prefs";
import { useShell } from "@/stores/shell";
import type { components } from "@/api/schema";

type Row = components["schemas"]["Row"];
type ColumnDef = components["schemas"]["ColumnDef"];
type TableModel = components["schemas"]["TableModel"];

const features = tableFeatures({
  columnFilteringFeature,
  globalFilteringFeature,
  filteredRowModel: createFilteredRowModel(),
  rowSortingFeature,
  sortedRowModel: createSortedRowModel(),
  columnVisibilityFeature,
  sortFns: { basic: sortFn_basic },
});

const col = createColumnHelper<typeof features, Row>();

function cellSortValue(row: Row, key: string): string | number {
  const cell = row.cells?.[key];
  if (typeof cell?.value === "number") return cell.value;
  return cell?.display ?? "";
}

function statusClass(display: string) {
  const d = display.toLowerCase();
  if (["running", "ready", "true", "active", "bound"].includes(d))
    return "text-emerald-400";
  if (["pending", "progressing", "warning"].includes(d)) return "text-amber-400";
  if (["failed", "error", "crashloopbackoff", "false"].includes(d))
    return "text-red-400";
  return "";
}

interface Props {
  model: TableModel;
  kind: string;
  kindName?: string;
  namespace?: string;
  onRowClick?: (row: Row) => void;
}

export function ResourceTable({
  model,
  kind,
  kindName,
  namespace,
  onRowClick,
}: Props) {
  const navigate = useNavigate();
  const context = useShell((s) => s.context);
  const { data: clusters } = useClusters();
  const protection = clusters?.find((c) => c.context === context)?.protection;
  const hiddenByKind = usePrefs((s) => s.hiddenColumns);
  const hidden = useMemo(() => hiddenByKind[kind] ?? [], [hiddenByKind, kind]);
  const toggleColumn = usePrefs((s) => s.toggleColumn);
  const [filter, setFilter] = useState("");

  const displayName =
    kindName ??
    (kind ? kind.charAt(0).toUpperCase() + kind.slice(1) : "");

  const columnVisibility = useMemo(
    () => Object.fromEntries(hidden.map((k) => [k, false])),
    [hidden],
  );

  const columns = useMemo<TableColumnDef<typeof features, Row, unknown>[]>(
    () =>
      (model.columns ?? []).map((c: ColumnDef) =>
        col.accessor((r): unknown => cellSortValue(r, c.key ?? ""), {
          id: c.key ?? "",
          header: c.label ?? c.key,
          cell: (info) => {
            const display =
              info.row.original.cells?.[c.key ?? ""]?.display ??
              String(info.getValue() ?? "");
            return (
              <span
                className={cn(
                  c.type === "status" && statusClass(display),
                  c.type === "number" && "tabular-nums",
                )}
              >
                {display}
              </span>
            );
          },
          sortFn: "basic",
        }),
      ),
    [model.columns],
  );

  const table = useTable({
    features,
    data: model.rows ?? [],
    columns,
    state: { globalFilter: filter, columnVisibility },
    globalFilterFn: (row, _id, value) =>
      Object.values(row.original.cells ?? {}).some((c) =>
        (c?.display ?? "").toLowerCase().includes(String(value).toLowerCase()),
      ) || (row.original.name ?? "").toLowerCase().includes(String(value).toLowerCase()),
  });

  return (
    <div className="flex h-full w-full flex-col">
      <header className="flex items-center justify-between border-b bg-card px-4 py-2 shrink-0 w-full">
        <div className="flex items-center gap-2 min-w-0">
          <h2 className="font-medium text-sm truncate">
            {displayName}
          </h2>
          {namespace && (
            <span className="text-xs text-muted-foreground whitespace-nowrap">
              in {namespace}
            </span>
          )}
          <span className="text-xs text-muted-foreground whitespace-nowrap">
            {table.getFilteredRowModel().rows.length} items
          </span>
        </div>
        <div className="flex items-center gap-2 shrink-0">
          <Input
            className="h-7 w-64"
            placeholder="Filter…"
            value={filter}
            aria-label="filter rows"
            onChange={(e) => setFilter(e.target.value)}
          />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="outline" size="sm">
                Columns
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuLabel>Visible columns</DropdownMenuLabel>
              {(model.columns ?? []).map((c) => (
                <DropdownMenuCheckboxItem
                  key={c.key}
                  checked={!hidden.includes(c.key ?? "")}
                  onCheckedChange={() => toggleColumn(kind, c.key ?? "")}
                >
                  {c.label ?? c.key}
                </DropdownMenuCheckboxItem>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </header>
      <div className="min-h-0 flex-1 overflow-auto w-full">
        <Table className="w-full min-w-full">
          <TableHeader>
            {table.getHeaderGroups().map((hg) => (
              <TableRow key={hg.id} className="hover:bg-transparent">
                {hg.headers.map((h) => (
                  <TableHead
                    key={h.id}
                    className="cursor-pointer select-none"
                    onClick={h.column.getToggleSortingHandler()}
                  >
                    <span className="inline-flex items-center gap-1">
                      {flexRender(h.column.columnDef.header, h.getContext())}
                      {h.column.getIsSorted() === "asc" ? (
                        <ArrowUp className="size-3" />
                      ) : h.column.getIsSorted() === "desc" ? (
                        <ArrowDown className="size-3" />
                      ) : (
                        <ArrowUpDown className="size-3 opacity-30" />
                      )}
                    </span>
                  </TableHead>
                ))}
                {context && <TableHead className="w-8" />}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {table.getRowModel().rows.map((r) => (
              <TableRow
                key={r.id}
                className="h-7 cursor-pointer"
                onClick={() =>
                  onRowClick
                    ? onRowClick(r.original)
                    : navigate(
                        `/r/${kind}/${r.original.namespace ?? "_all"}/${r.original.name}`,
                      )
                }
              >
                {r.getVisibleCells().map((c) => (
                  <TableCell key={c.id} className="whitespace-nowrap">
                    {flexRender(c.column.columnDef.cell, c.getContext())}
                  </TableCell>
                ))}
                {context && r.original.name && (
                  <TableCell
                    className="w-8"
                    onClick={(e) => e.stopPropagation()}
                  >
                    <RowActionsMenu
                      context={context}
                      target={{
                        kind,
                        namespace: r.original.namespace,
                        name: r.original.name,
                      }}
                      protection={protection}
                      labels={r.original.labels}
                    />
                  </TableCell>
                )}
              </TableRow>
            ))}
            {table.getRowModel().rows.length === 0 && (
              <TableRow>
                <TableCell
                  colSpan={columns.length}
                  className="py-8 text-center text-muted-foreground"
                >
                  No {kind} match.
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>
    </div>
  );
}
