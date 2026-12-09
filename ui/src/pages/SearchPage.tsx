import { useMemo } from "react";
import { useNavigate, useSearchParams } from "react-router";
import { useSearch } from "@/hooks/api";
import { useShell } from "@/stores/shell";
import { useTabs } from "@/stores/tabs";

export function SearchPage() {
  const [params] = useSearchParams();
  const q = params.get("q") ?? "";
  const navigate = useNavigate();
  const context = useShell((s) => s.context);
  const openTab = useTabs((s) => s.openTab);
  const { data: hits } = useSearch(context, q);

  const grouped = useMemo(() => {
    const map = new Map<string, typeof hits>();
    for (const h of hits ?? []) {
      const g = h.kindName ?? h.kind ?? "Other";
      map.set(g, [...(map.get(g) ?? []), h]);
    }
    return [...map.entries()].sort(([a], [b]) => a.localeCompare(b));
  }, [hits]);

  const open = (kind: string, namespace?: string, name?: string) => {
    openTab({ kind, namespace });
    if (name) {
      navigate(`/r/${kind}/${namespace ?? "_all"}/${name}`);
    } else {
      navigate(`/k/${kind}${namespace ? `?ns=${namespace}` : ""}`);
    }
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h1 className="text-base font-semibold">
          Search results for &ldquo;{q}&rdquo;
        </h1>
      </header>
      <div className="flex-1 overflow-auto p-4">
        {grouped.length === 0 && (
          <p className="text-muted-foreground">No matches.</p>
        )}
        {grouped.map(([group, items]) => (
          <section key={group} className="mb-4">
            <h2 className="mb-1 text-xs font-semibold uppercase tracking-wide text-muted-foreground">
              {group}
            </h2>
            {(items ?? []).map((h) => (
              <button
                key={`${h.kind}/${h.namespace}/${h.name}`}
                className="block w-full rounded-sm px-2 py-1 text-left hover:bg-accent"
                onClick={() =>
                  h.kind && open(h.kind, h.namespace ?? undefined, h.name)
                }
              >
                {h.name}
                {h.namespace && (
                  <span className="ml-2 text-xs text-muted-foreground">
                    {h.namespace}
                  </span>
                )}
              </button>
            ))}
          </section>
        ))}
      </div>
    </div>
  );
}
