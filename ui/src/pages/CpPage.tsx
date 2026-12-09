import { useState } from "react";
import { useParams } from "react-router";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { useShell } from "@/stores/shell";

/**
 * Pod file copy — download streams a tar from cp/download; upload PUTs a
 * tar archive to cp/upload (hosted mode proxies through the same paths).
 */
export function CpPage() {
  const { namespace, name } = useParams<{ kind: string; namespace: string; name: string }>();
  const context = useShell((s) => s.context);
  const [remotePath, setRemotePath] = useState("/");
  const [container, setContainer] = useState("");
  const [status, setStatus] = useState<string | null>(null);

  const qs = () => {
    const p = new URLSearchParams({ path: remotePath });
    if (container) p.set("container", container);
    return p.toString();
  };

  const download = () => {
    const a = document.createElement("a");
    a.href = `/api/clusters/${context}/pods/${namespace}/${name}/cp/download?${qs()}`;
    a.download = `${name}.tar`;
    a.click();
  };

  const upload = async (file: File | undefined) => {
    if (!file || !context) return;
    setStatus(null);
    const res = await fetch(
      `/api/clusters/${context}/pods/${namespace}/${name}/cp/upload?${qs()}`,
      {
        method: "PUT",
        credentials: "same-origin",
        headers: { "Content-Type": "application/x-tar" },
        body: file,
      },
    );
    setStatus(res.ok ? "Uploaded" : `Upload failed: ${res.status}`);
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">Copy files — {namespace}/{name}</h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        <div className="mb-3 flex items-center gap-2">
          <Input
            value={remotePath}
            onChange={(e) => setRemotePath(e.target.value)}
            placeholder="remote path"
            className="h-7 w-64"
            aria-label="remote path"
          />
          <Input
            value={container}
            onChange={(e) => setContainer(e.target.value)}
            placeholder="container"
            className="h-7 w-40"
            aria-label="container"
          />
          <Button size="sm" variant="outline" onClick={download}>
            Download tar
          </Button>
          <label className="text-xs">
            <input
              type="file"
              accept=".tar"
              className="hidden"
              aria-label="upload tar"
              onChange={(e) => upload(e.target.files?.[0])}
            />
            <Button size="sm" variant="outline" asChild>
              <span>Upload tar…</span>
            </Button>
          </label>
        </div>
        {status && <p className="text-xs text-muted-foreground">{status}</p>}
      </div>
    </div>
  );
}
