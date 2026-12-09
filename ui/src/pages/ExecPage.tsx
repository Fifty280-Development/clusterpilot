import { useEffect, useRef, useState } from "react";
import { useParams, useSearchParams } from "react-router";
import { Terminal as XTerm } from "@xterm/xterm";
import { FitAddon } from "@xterm/addon-fit";
import { Input } from "@/components/ui/input";
import { CHANNEL_ATTACH, CHANNEL_EXEC, type Frame } from "@/ws/client";
import { useSocket } from "@/ws/context";
import { useShell } from "@/stores/shell";
import "@xterm/xterm/css/xterm.css";

interface ExecFrame {
  stream?: string;
  data?: string;
  notice?: string;
}

function decode(b64?: string): Uint8Array {
  if (!b64) return new Uint8Array();
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

/**
 * Exec/attach terminal over the `exec`/`attach` channels — a real xterm
 * surface: base64 byte frames → term.write, term.onData → base64
 * *-input messages, fit/resize → *-resize with cols/rows.
 */
export function ExecPage() {
  const { kind, namespace, name } = useParams<{
    kind: string;
    namespace: string;
    name: string;
  }>();
  const context = useShell((s) => s.context);
  const attach = kind === "attach";
  const channel = attach ? CHANNEL_ATTACH : CHANNEL_EXEC;
  const [params] = useSearchParams();
  const [container, setContainer] = useState(params.get("container") ?? "");

  return (
    <TerminalView
      key={`${context}/${kind}/${namespace}/${name}/${container}`}
      context={context}
      channel={channel}
      attach={attach}
      namespace={namespace}
      name={name}
      container={container}
      onContainerChange={setContainer}
    />
  );
}

function TerminalView({
  context,
  channel,
  attach,
  namespace,
  name,
  container,
  onContainerChange,
}: {
  context: string | null;
  channel: string;
  attach: boolean;
  namespace: string | undefined;
  name: string | undefined;
  container: string;
  onContainerChange: (c: string) => void;
}) {
  const socket = useSocket();
  const [notice, setNotice] = useState<string | null>(null);
  const hostRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!socket || !context || !namespace || !name || !hostRef.current) return;
    const term = new XTerm({ convertEol: true, fontSize: 12 });
    const fit = new FitAddon();
    term.loadAddon(fit);
    term.open(hostRef.current);
    try {
      fit.fit();
    } catch {
      /* jsdom has no layout — fit is a no-op in tests */
    }

    const sub = socket.subscribe({
      channel,
      context,
      namespace,
      kind: name,
      params: {
        pod: name,
        ...(container ? { container } : {}),
        ...(attach
          ? {}
          : { command: ["/bin/sh", "-c", "exec /bin/sh || exec /bin/bash"] }),
      },
    });

    const off = socket.onFrame(channel, (frame: Frame) => {
      const p = frame.payload as ExecFrame | undefined;
      if (!p) return;
      if (p.notice) setNotice(p.notice);
      const bytes = decode(p.data);
      if (bytes.length) term.write(bytes);
    });

    const inputType = attach ? "attach-input" : "exec-input";
    const dataSub = term.onData((data) => {
      socket.sendMessage({
        type: inputType,
        channel,
        context,
        namespace,
        kind: name,
        params: { pod: name, data: btoa(data) },
      });
    });

    const resizeSub = term.onResize(({ cols, rows }) => {
      socket.sendMessage({
        type: "exec-resize",
        channel,
        context,
        namespace,
        kind: name,
        params: { pod: name, cols, rows },
      });
    });

    const observer = new ResizeObserver(() => {
      try {
        fit.fit();
      } catch {
        /* ignore */
      }
    });
    observer.observe(hostRef.current);

    return () => {
      observer.disconnect();
      resizeSub.dispose();
      dataSub.dispose();
      off();
      socket.unsubscribe(sub);
      term.dispose();
    };
  }, [socket, context, channel, attach, namespace, name, container]);

  return (
    <div className="flex h-full flex-col">
      <header className="flex items-center gap-2 border-b bg-card px-4 py-2 shrink-0">
        <span className="text-sm font-medium">
          {attach ? "attach" : "exec"} {name}
        </span>
        <Input
          value={container}
          onChange={(e) => onContainerChange(e.target.value)}
          placeholder="container (optional)"
          className="h-7 w-48"
          aria-label="container"
        />
        {notice && (
          <span className="text-xs text-muted-foreground">{notice}</span>
        )}
      </header>
      <div
        ref={hostRef}
        className="min-h-0 flex-1 bg-black p-1"
        data-testid="terminal"
      />
    </div>
  );
}
