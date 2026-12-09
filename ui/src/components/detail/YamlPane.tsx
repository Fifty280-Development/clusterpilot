import { useState } from "react";
import CodeMirror from "@uiw/react-codemirror";
import { yaml as yamlLang } from "@codemirror/lang-yaml";
import { api } from "@/api/client";
import { Button } from "@/components/ui/button";

interface Props {
  context: string;
  kind: string;
  namespace: string;
  name: string;
  yaml: string;
  onSaved?: () => void;
}

export function YamlPane({ context, kind, namespace, name, yaml, onSaved }: Props) {
  const [text, setText] = useState(yaml);
  const [error, setError] = useState<string | null>(null);
  const [status, setStatus] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const path = {
    context,
    kind,
    name,
  };
  const query = { namespace };

  const save = async () => {
    setBusy(true);
    setError(null);
    setStatus(null);
    try {
      const { data: preview, error: diffErr } = await api.POST(
        "/api/clusters/{context}/kinds/{kind}/{name}/yaml/diff",
        {
          params: { path, query },
          body: { yaml: text },
        },
      );
      if (diffErr || !preview) {
        setError(
          typeof diffErr === "object" && diffErr && "error" in diffErr
            ? String((diffErr as { error: unknown }).error)
            : "Diff preview failed",
        );
        return;
      }
      if (!preview.changed) {
        setStatus("No changes.");
        return;
      }
      const { error: patchErr } = await api.PATCH(
        "/api/clusters/{context}/kinds/{kind}/{name}/yaml",
        {
          params: { path, query },
          body: { patch: preview.patch },
        },
      );
      if (patchErr) {
        setError(
          typeof patchErr === "object" && patchErr && "error" in patchErr
            ? String((patchErr as { error: unknown }).error)
            : "Apply failed",
        );
        return;
      }
      setStatus("Saved.");
      onSaved?.();
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="flex h-full flex-col border-l bg-card">
      <header className="flex items-center justify-between border-b bg-card px-4 py-2 shrink-0">
        <span className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
          YAML
        </span>
        <div className="flex items-center gap-1">
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              void navigator.clipboard.writeText(text);
              setStatus("Copied to clipboard.");
            }}
          >
            Copy
          </Button>
          <Button size="sm" onClick={save} disabled={busy}>
            {busy ? "Saving…" : "Save"}
          </Button>
        </div>
      </header>
      <div className="min-h-0 flex-1 overflow-auto text-xs [&_.cm-editor]:h-full [&_.cm-scroller]:font-mono">
        <CodeMirror
          value={text}
          onChange={setText}
          extensions={[yamlLang()]}
          theme="dark"
          height="100%"
          basicSetup={{ foldGutter: false }}
        />
      </div>
      {error && (
        <div className="border-t px-3 py-2 text-xs text-destructive">{error}</div>
      )}
      {status && !error && (
        <div className="border-t px-3 py-2 text-xs text-muted-foreground">
          {status}
        </div>
      )}
    </div>
  );
}
