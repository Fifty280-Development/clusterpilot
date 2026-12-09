import { useQueries, useQuery } from "@tanstack/react-query";
import { api } from "@/api/client";

async function unwrap<T>(data: T | undefined, error: unknown): Promise<T> {
  if (error) throw error;
  return data as T;
}

export const useHelmReleases = (ctx: string | null, ns?: string) =>
  useQuery({
    queryKey: ["helm", ctx, ns],
    enabled: !!ctx,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{context}/helm/releases", {
          params: {
            path: { context: ctx! },
            query: { namespace: ns },
          },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useHelmAvailability = (ctx: string | null) =>
  useQuery({
    queryKey: ["helm-availability", ctx],
    enabled: !!ctx,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{ctx}/helm/availability", {
          params: { path: { ctx: ctx! } },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useHelmRelease = (ctx: string | null, ns?: string, name?: string) =>
  useQuery({
    queryKey: ["helm", ctx, ns, name],
    enabled: !!ctx && !!ns && !!name,
    queryFn: async () =>
      unwrap(
        ...(await api.GET(
          "/api/clusters/{context}/helm/releases/{namespace}/{name}",
          { params: { path: { context: ctx!, namespace: ns!, name: name! } } },
        ).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useHelmResources = (ctx: string | null, ns?: string, name?: string) =>
  useQuery({
    queryKey: ["helm-resources", ctx, ns, name],
    enabled: !!ctx && !!ns && !!name,
    queryFn: async () =>
      unwrap(
        ...(await api.GET(
          "/api/clusters/{context}/helm/releases/{namespace}/{name}/resources",
          { params: { path: { context: ctx!, namespace: ns!, name: name! } } },
        ).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useHelmOp = (ctx: string | null, opId: string | null) =>
  useQuery({
    queryKey: ["helm-op", ctx, opId],
    enabled: !!ctx && !!opId,
    refetchInterval: (q) =>
      q.state.data?.state === "running" ? 1500 : false,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{ctx}/helm/ops/{opId}", {
          params: { path: { ctx: ctx!, opId: opId! } },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useForwards = (ctx: string | null) =>
  useQuery({
    queryKey: ["portforwards", ctx],
    enabled: !!ctx,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{ctx}/portforwards", {
          params: { path: { ctx: ctx! } },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useSavedForwards = () =>
  useQuery({
    queryKey: ["saved-forwards"],
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/portforwards/saved").then(
          (r) => [r.data, r.error] as const,
        )),
      ),
  });

/** Cluster health findings, optionally namespace-scoped; polls on a 30s cadence. */
export const useHealth = (ctx: string | null, ns?: string) =>
  useQuery({
    queryKey: ["health", ctx, ns],
    enabled: !!ctx,
    refetchInterval: 30_000,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{context}/health", {
          params: { path: { context: ctx! }, query: { namespace: ns } },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

/**
 * Health fan-out for the board page — one query per connected context,
 * sharing the same queryKey as {@link useHealth} so the cache is reused.
 */
export const useHealthBoard = (contexts: string[]) =>
  useQueries({
    queries: contexts.map((ctx) => ({
      queryKey: ["health", ctx, undefined],
      refetchInterval: 30_000,
      queryFn: async () =>
        unwrap(
          ...(await api.GET("/api/clusters/{context}/health", {
            params: { path: { context: ctx } },
          }).then((r) => [r.data, r.error] as const)),
        ),
    })),
  });

/** Aggregated per-namespace counts/health for the given namespace names. */
export const useNamespaceOverview = (ctx: string | null, names: string[]) =>
  useQuery({
    queryKey: ["nsOverview", ctx, names.join(",")],
    enabled: !!ctx && names.length > 0,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{context}/namespaces/overview", {
          params: {
            path: { context: ctx! },
            query: { namespaces: names },
          },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

/** Per-bucket log-line counts for a pod/workload target (`kind/name`). */
export const useLogHistogram = (
  ctx: string | null,
  target: string | null,
  ns?: string,
) =>
  useQuery({
    queryKey: ["logHistogram", ctx, target, ns],
    enabled: !!ctx && !!target,
    queryFn: async () =>
      unwrap(
        ...(await api.GET("/api/clusters/{context}/logs/histogram", {
          params: {
            path: { context: ctx! },
            query: { target: target!, namespace: ns },
          },
        }).then((r) => [r.data, r.error] as const)),
      ),
  });

export const useMetrics = (ctx: string | null, scope: "pods" | "nodes", ns?: string) =>
  useQuery({
    queryKey: ["metrics", ctx, scope, ns],
    enabled: !!ctx,
    queryFn: async () =>
      scope === "pods"
        ? unwrap(
            ...(await api.GET("/api/clusters/{context}/metrics/pods", {
              params: { path: { context: ctx! }, query: { namespace: ns } },
            }).then((r) => [r.data, r.error] as const)),
          )
        : unwrap(
            ...(await api.GET("/api/clusters/{context}/metrics/nodes", {
              params: { path: { context: ctx! } },
            }).then((r) => [r.data, r.error] as const)),
          ),
  });
