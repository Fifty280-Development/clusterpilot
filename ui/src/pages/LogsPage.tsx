import { useEffect, useRef, useState } from "react";
import { useParams } from "react-router";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { CHANNEL_LOGS, type Frame } from "@/ws/client";
import { useSocket } from "@/ws/context";
import { useShell } from "@/stores/shell";
import { useLogHistogram } from "@/hooks/tools";

interface LogLine {
  pod?: string;
  container?: string;
  line?: string;
  timestamp?: string;
  level?: string;
  notice?: string;
}

const MAX_LINES = 2000;

const LEVEL_CLASS: Record<string, string> = {
  fatal: "text-red-400 font-semibold",
  severe: "text-red-400 font-semibold",
  error: "text-red-400",
  err: "text-red-400",
  warn: "text-amber-300",
  warning: "text-amber-300",
  notice: "text-sky-300",
  info: "",
  debug: "text-muted-foreground",
  trace: "text-muted-foreground opacity-70",
};

function levelKey(l: LogLine): string {
  // Server classifies the level; fall back to scanning the line text.
  const raw = (l.level ?? "").toLowerCase();
  if (raw && LEVEL_CLASS[raw] !== undefined) return raw;
  const m = /\b(FATAL|SEVERE|ERROR|ERR|WARN(?:ING)?|INFO|DEBUG|TRACE)\b/i.exec(
    l.line ?? "",
  );
  return m?.[1]?.toLowerCase() ?? "info";
}

/** Pod/workload log stream — `logs` channel frames rendered with pause/resume. */
export function LogsPage() {
  const { kind, namespace, name } = useParams<{
    kind: string;
    namespace: string;
    name: string;
  }>();
  const context = useShell((s) => s.context);
  return (
    <LogStream
      key={`${context}/${kind}/${namespace}/${name}`}
      context={context}
      kind={kind}
      namespace={namespace}
      name={name}
    />
  );
}

/** Volume strip of log-line counts per time bucket (GET /logs/histogram). */
function LogHistogramStrip({
  context,
  target,
  namespace,
}: {
  context: string | null;
  target: string;
  namespace: string;
}) {
  const { data } = useLogHistogram(context, target, namespace);
  const buckets = data?.buckets ?? [];
  if (buckets.length === 0) return null;
  const max = Math.max(...buckets.map((b) => b.count ?? 0), 1);
  return (
    <div className="border-b px-3 py-1" data-testid="log-histogram">
      <div className="flex h-10 items-end gap-px">
        {buckets.map((b, i) => (
          <div
            key={i}
            title={`${b.bucketStart ?? ""} — ${b.count ?? 0} lines`}
            className="min-w-0 flex-1 rounded-t-sm bg-sky-600/70"
            style={{ height: `${Math.max(4, ((b.count ?? 0) / max) * 100)}%` }}
          />
        ))}
      </div>
      {data?.truncated && (
        <p className="mt-0.5 text-[10px] text-amber-300">
          histogram truncated (line cap or timeout)
        </p>
      )}
    </div>
  );
}

function LogStream({
  context,
  kind,
  namespace,
  name,
}: {
  context: string | null;
  kind: string | undefined;
  namespace: string | undefined;
  name: string | undefined;
}) {
  const socket = useSocket();
  const [paused, setPaused] = useState(false);
  const [buffered, setBuffered] = useState(0);
  const [filter, setFilter] = useState("");
  const [lines, setLines] = useState<LogLine[]>([]);
  const buffer = useRef<LogLine[]>([]);
  const pausedRef = useRef(false);

  useEffect(() => {
    if (!socket || !context || !namespace || !name) return;
    const sub = socket.subscribe({
      channel: CHANNEL_LOGS,
      context,
      namespace,
      params: {
        source: kind === "pods" ? "pods" : (kind ?? "pods"),
        name,
        tail: 200,
      },
    });
    const off = socket.onFrame(CHANNEL_LOGS, (frame: Frame) => {
      if (frame.type !== "log" || !frame.payload) return;
      const line = frame.payload as LogLine;
      if (pausedRef.current) {
        buffer.current.push(line);
        setBuffered((n) => n + 1);
        return;
      }
      setLines((prev) => [...prev.slice(-MAX_LINES), line]);
    });
    return () => {
      off();
      socket.unsubscribe(sub);
    };
  }, [socket, context, kind, namespace, name]);

  const togglePause = () => {
    if (pausedRef.current && buffer.current.length) {
      const flush = buffer.current;
      buffer.current = [];
      setBuffered(0);
      setLines((prev) => [...prev, ...flush].slice(-MAX_LINES));
    }
    pausedRef.current = !pausedRef.current;
    setPaused(pausedRef.current);
  };

  const visible = filter
    ? lines.filter((l) => (l.line ?? l.notice ?? "").includes(filter))
    : lines;

  return (
    <div className="flex h-full flex-col">
      <header className="flex items-center gap-2 border-b bg-card px-4 py-2 shrink-0">
        <span className="text-sm font-medium">
          {kind}/{name}
        </span>
        <Input
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
          placeholder="Filter lines…"
          className="h-7 w-56"
          aria-label="filter logs"
        />
        <Button variant="outline" size="sm" onClick={togglePause}>
          {paused ? "Resume" : "Pause"}
        </Button>
        {paused && buffered > 0 && (
          <span className="text-xs text-muted-foreground">
            +{buffered} buffered
          </span>
        )}
      </header>
      {context && namespace && name && (
        <LogHistogramStrip
          context={context}
          target={`${kind ?? "pods"}/${name}`}
          namespace={namespace}
        />
      )}
      <pre
        className="min-h-0 flex-1 overflow-auto p-3 font-mono text-xs"
        data-testid="log-output"
      >
        {visible.map((l, i) => (
          <div key={i} className={LEVEL_CLASS[levelKey(l)] ?? ""}>
            {l.notice ? (
              <span className="text-muted-foreground">[{l.notice}]</span>
            ) : (
              <>
                {l.timestamp && (
                  <span className="text-muted-foreground">
                    {l.timestamp}{" "}
                  </span>
                )}
                {l.container && (
                  <span className="text-sky-400">{l.container} </span>
                )}
                {l.line}
              </>
            )}
          </div>
        ))}
      </pre>
    </div>
  );
}
