import { useRef, useState } from "react";
import { Trash2, Upload } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  useDeleteKubeconfig,
  useSavedKubeconfigs,
  useSaveKubeconfig,
} from "@/hooks/api";
import { useShell } from "@/stores/shell";

/**
 * Managed kubeconfig copies — upload persists a caller-owned copy whose
 * contexts become selectable in the picker; delete removes it.
 */
export function KubeconfigsPage() {
  const { mode } = useShell();
  const { data: saved } = useSavedKubeconfigs();
  const save = useSaveKubeconfig();
  const del = useDeleteKubeconfig();
  const fileRef = useRef<HTMLInputElement>(null);
  const [picked, setPicked] = useState<File | null>(null);

  const upload = () => {
    if (picked) save.mutate(picked, { onSuccess: () => setPicked(null) });
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <div className="flex items-center gap-2">
          <h2 className="font-medium">Kubeconfigs</h2>
          <span className="text-xs text-muted-foreground">
            {saved?.length ?? 0} saved
          </span>
        </div>
      </header>
      <div className="flex-1 overflow-auto p-4">
        <p className="mb-3 text-xs text-muted-foreground">
          {mode === "hosted"
            ? "Uploaded kubeconfigs are stored encrypted against your account."
            : "Uploaded kubeconfigs are stored locally under the server."}
        </p>

        <div className="mb-4 flex items-center gap-2">
          <input
            ref={fileRef}
            type="file"
            aria-label="kubeconfig file"
            className="text-xs file:mr-2 file:rounded-sm file:border file:bg-transparent file:px-2 file:py-1 file:text-xs"
            onChange={(e) => setPicked(e.target.files?.[0] ?? null)}
          />
          <Button
            size="sm"
            disabled={!picked || save.isPending}
            onClick={upload}
          >
            <Upload className="mr-1 size-3.5" />
            {save.isPending ? "Uploading…" : "Upload"}
          </Button>
        </div>

        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Name</TableHead>
              <TableHead>Source</TableHead>
              <TableHead>Contexts</TableHead>
              <TableHead>Added</TableHead>
              <TableHead className="w-10" />
            </TableRow>
          </TableHeader>
          <TableBody>
            {(saved ?? []).map((k) => (
              <TableRow key={k.name}>
                <TableCell className="font-medium">{k.name}</TableCell>
                <TableCell className="max-w-64 truncate">
                  {k.source ?? "—"}
                </TableCell>
                <TableCell>
                  {(k.contexts ?? []).join(", ") || "—"}
                </TableCell>
                <TableCell>
                  {k.addedAt ? new Date(k.addedAt).toLocaleString() : "—"}
                </TableCell>
                <TableCell>
                  <Button
                    variant="ghost"
                    size="sm"
                    aria-label={`delete ${k.name}`}
                    onClick={() => k.name && del.mutate(k.name)}
                  >
                    <Trash2 className="size-3.5" />
                  </Button>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        {(saved?.length ?? 0) === 0 && (
          <p className="mt-2 text-xs text-muted-foreground">
            No saved kubeconfigs — the picker still lists the default
            kubeconfig&apos;s contexts.
          </p>
        )}
      </div>
    </div>
  );
}
