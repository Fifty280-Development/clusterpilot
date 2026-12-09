import { useEffect } from "react";
import { useParams, useSearchParams } from "react-router";
import { useTabs } from "@/stores/tabs";
import { useShell } from "@/stores/shell";
import { usePrefs } from "@/stores/prefs";
import { useKinds, useKindTable } from "@/hooks/api";
import { useWatchBridge } from "@/ws/bridge";
import { ResourceTable } from "@/components/table/ResourceTable";

export function KindPage() {
  const { kind } = useParams<{ kind: string }>();
  const [params] = useSearchParams();
  const openTab = useTabs((s) => s.openTab);
  const { context, namespace } = useShell();
  const pushRecent = usePrefs((s) => s.pushRecent);
  const { data: kinds } = useKinds(context);

  const ns = params.get("ns") ?? namespace ?? undefined;
  const kindInfo = kinds?.find((k) => k.kind === kind);
  const effectiveNs = kindInfo?.namespaced === false ? undefined : ns;

  const { data: model, isLoading, error } = useKindTable(
    context,
    kind,
    effectiveNs,
  );
  useWatchBridge(context, kind, effectiveNs);

  useEffect(() => {
    if (kind) {
      openTab({ kind, namespace: effectiveNs });
      pushRecent(kind);
    }
  }, [kind, effectiveNs, openTab, pushRecent]);

  if (!kind) return null;

  const kindTitle =
    kindInfo?.kindName ??
    (kind ? kind.charAt(0).toUpperCase() + kind.slice(1) : "");

  if (isLoading)
    return (
      <div className="flex h-full w-full flex-col">
        <header className="flex items-center gap-2 border-b bg-card px-4 py-2 shrink-0 w-full">
          <h2 className="font-medium text-sm">{kindTitle}</h2>
          {effectiveNs && (
            <span className="text-xs text-muted-foreground">in {effectiveNs}</span>
          )}
        </header>
        <div className="p-4 text-sm text-muted-foreground">Loading…</div>
      </div>
    );
  if (error || !model)
    return (
      <div className="flex h-full w-full flex-col">
        <header className="flex items-center gap-2 border-b bg-card px-4 py-2 shrink-0 w-full">
          <h2 className="font-medium text-sm">{kindTitle}</h2>
          {effectiveNs && (
            <span className="text-xs text-muted-foreground">in {effectiveNs}</span>
          )}
        </header>
        <div className="p-4 text-sm text-destructive">
          Failed to load {kindTitle}.
        </div>
      </div>
    );

  return (
    <ResourceTable
      model={model}
      kind={kind}
      kindName={kindInfo?.kindName}
      namespace={effectiveNs}
    />
  );
}
