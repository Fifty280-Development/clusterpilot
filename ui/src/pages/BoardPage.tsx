import { Link } from "react-router";
import { KindCards } from "@/components/KindCards";
import { useClusters } from "@/hooks/api";
import { useHealthBoard } from "@/hooks/tools";
import { useShell } from "@/stores/shell";

/** Multi-cluster health board — one card per CONNECTED context. */
export function BoardPage() {
  const { data: clusters } = useClusters();
  const setContext = useShell((s) => s.setContext);

  const connected = (clusters ?? []).filter((c) => c.status === "CONNECTED");
  const contexts = connected
    .map((c) => c.context ?? "")
    .filter((ctx) => ctx !== "");
  const results = useHealthBoard(contexts);

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">Health board</h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        {clusters !== undefined && connected.length === 0 && (
          <p className="text-xs text-muted-foreground">
            No connected clusters — connect a cluster to see its health.
          </p>
        )}
        <div className="mt-3 grid gap-3">
          {connected.map((c, i) => {
            const ctx = c.context ?? "";
            const q = results[i];
            return (
              <section
                key={ctx}
                data-testid={`board-card-${ctx}`}
                className="rounded-md border border-border p-3"
              >
                <div className="flex items-center justify-between">
                  <Link
                    to="/health"
                    onClick={() => setContext(ctx)}
                    className="font-medium text-sky-400 hover:underline"
                  >
                    {ctx}
                  </Link>
                  <span className="text-xs text-muted-foreground">
                    {c.status}
                  </span>
                </div>
                {q?.isPending && (
                  <div
                    data-testid="card-skeleton"
                    className="mt-3 grid gap-2 sm:grid-cols-2 lg:grid-cols-3"
                  >
                    {[0, 1, 2].map((n) => (
                      <div
                        key={n}
                        className="h-16 animate-pulse rounded-md bg-accent/40"
                      />
                    ))}
                  </div>
                )}
                {q?.isError && (
                  <p className="mt-3 text-xs text-red-400">
                    Health fetch failed for this context.
                  </p>
                )}
                {q?.isSuccess && <KindCards kinds={q.data?.kinds ?? []} />}
              </section>
            );
          })}
        </div>
      </div>
    </div>
  );
}
