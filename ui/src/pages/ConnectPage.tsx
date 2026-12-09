import { useMemo } from "react";
import { Link, useNavigate } from "react-router";
import { Plug } from "lucide-react";
import { Button } from "@/components/ui/button";
import { useClusters, useConnect, useContexts } from "@/hooks/api";
import { statusDot } from "@/lib/status-dot";
import { useShell } from "@/stores/shell";

/** Cluster selection landing — pick a kubeconfig context to connect. */
export function ConnectPage() {
  const navigate = useNavigate();
  const setContext = useShell((s) => s.setContext);
  const { data: contexts } = useContexts();
  const { data: clusters } = useClusters();
  const connect = useConnect();
  const connByCtx = useMemo(
    () => new Map((clusters ?? []).map((c) => [c.context, c] as const)),
    [clusters],
  );

  const pick = (ctx: string) => {
    setContext(ctx);
    connect.mutate(ctx, { onSuccess: () => navigate("/board") });
  };

  return (
    <div className="flex h-full flex-col overflow-auto text-sm">
      <header className="border-b bg-card px-4 py-2 shrink-0">
        <h2 className="font-medium">Connect to a cluster</h2>
      </header>
      <div className="flex-1 overflow-auto p-4">
        <p className="text-xs text-muted-foreground">
          Pick a kubeconfig context — connected clusters show up on the health
          board.
        </p>
        <div className="mt-3 grid gap-2 sm:max-w-md">
          {(contexts ?? []).map((ci) => {
            const conn = connByCtx.get(ci.name ?? "");
            return (
              <div
                key={ci.name}
                className="flex items-center gap-2 rounded-md border border-border px-3 py-2"
              >
                <span
                  className={`size-2 rounded-full ${statusDot(conn?.status)}`}
                  aria-hidden
                />
                <span className="flex-1 truncate">
                  {ci.name}
                  {ci.currentContext && (
                    <span className="ml-2 text-xs text-muted-foreground">
                      current
                    </span>
                  )}
                  {conn?.protection === "READ_ONLY" && (
                    <span className="ml-2 text-xs text-muted-foreground">
                      read-only
                    </span>
                  )}
                </span>
                <Button
                  size="sm"
                  variant="outline"
                  aria-label={`connect ${ci.name}`}
                  disabled={
                    !ci.name || connect.isPending || conn?.status === "CONNECTED"
                  }
                  onClick={() => ci.name && pick(ci.name)}
                >
                  <Plug className="mr-1 size-3.5" />
                  {conn?.status === "CONNECTED"
                    ? "Connected"
                    : connect.isPending
                      ? "Connecting…"
                      : "Connect"}
                </Button>
              </div>
            );
          })}
        </div>
        {contexts !== undefined && (contexts.length ?? 0) === 0 && (
          <p className="mt-3 text-xs text-muted-foreground">
            No kubeconfig contexts found — upload one on the{" "}
            <Link to="/kubeconfigs" className="text-sky-400 hover:underline">
              Kubeconfigs
            </Link>{" "}
            page.
          </p>
        )}
      </div>
    </div>
  );
}
