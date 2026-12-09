import { useState } from "react";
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
import { useForwards, useSavedForwards } from "@/hooks/tools";
import { useShell } from "@/stores/shell";

/** Active tunnels + saved forwards (REQ-008.2). */
export function ForwardsPage() {
  const context = useShell((s) => s.context);
  const qc = useQueryClient();
  const { data: forwards } = useForwards(context);
  const { data: saved } = useSavedForwards();
  const [form, setForm] = useState({ kind: "pods", namespace: "", name: "", localPort: "", remotePort: "" });

  const refresh = () => {
    qc.invalidateQueries({ queryKey: ["portforwards", context] });
    qc.invalidateQueries({ queryKey: ["saved-forwards"] });
  };

  const create = async () => {
    if (!context) return;
    await apiRequest("POST", "/api/clusters/{ctx}/portforwards", context, undefined, {
      kind: form.kind,
      namespace: form.namespace,
      name: form.name,
      localPort: Number(form.localPort),
      remotePort: Number(form.remotePort),
    });
    refresh();
  };

  const stop = async (id?: string) => {
    if (!context || !id) return;
    await apiRequest("DELETE", `/api/clusters/{ctx}/portforwards/${id}`, context, undefined);
    refresh();
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">Port forwards</h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        <div className="mb-3 flex gap-2">
          {(["kind", "namespace", "name", "localPort", "remotePort"] as const).map((k) => (
            <Input
              key={k}
              value={form[k]}
              onChange={(e) => setForm({ ...form, [k]: e.target.value })}
              placeholder={k}
              className="h-7 w-28"
              aria-label={k}
            />
          ))}
          <Button size="sm" onClick={create}>Start</Button>
        </div>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Target</TableHead>
              <TableHead>Local</TableHead>
              <TableHead>Remote</TableHead>
              <TableHead>State</TableHead>
              <TableHead />
            </TableRow>
          </TableHeader>
          <TableBody>
            {(forwards ?? []).map((f) => (
              <TableRow key={f.id}>
                <TableCell>{f.targetKind}/{f.namespace}/{f.name}</TableCell>
                <TableCell>{f.localPort}</TableCell>
                <TableCell>{f.remotePort}</TableCell>
                <TableCell>{f.state}</TableCell>
                <TableCell>
                  <Button variant="ghost" size="sm" onClick={() => stop(f.id)}>Stop</Button>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        <h2 className="mt-4 font-medium">Saved</h2>
        {(saved ?? []).map((s) => (
          <div key={s.name} className="flex items-center gap-2 py-1 text-xs">
            <span>{s.name}: {s.kind}/{s.namespace}/{s.target}:{s.remotePort} → :{s.localPort}</span>
            <Button
              variant="ghost"
              size="sm"
              onClick={async () => {
                await apiRequest("POST", `/api/portforwards/saved/${s.name}/launch`, context ?? "", undefined);
                refresh();
              }}
            >
              Launch
            </Button>
          </div>
        ))}
      </div>
    </div>
  );
}
