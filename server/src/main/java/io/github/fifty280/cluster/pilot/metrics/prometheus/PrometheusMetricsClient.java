package io.github.fifty280.cluster.pilot.metrics.prometheus;

import io.github.fifty280.cluster.pilot.metrics.dto.UsageReport.Usage;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.ToLongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * REQ-401.3 — PromQL instant-query client mapping Prometheus usage onto the
 * existing {@link Usage} DTO rows (ConOps §3.1, §6 uniformity — the wire shape
 * is unchanged, so Prometheus-sourced rows are indistinguishable from
 * metrics-server rows once the informer requests/limits join is applied by
 * {@code MetricsService}).
 *
 * <p>The client consumes a resolved {@link Endpoint} — the output shape of the
 * wave-1 resolver (IMPL-prometheus-detect) — rather than depending on the
 * resolver itself: an in-cluster {@link Endpoint.ServiceProxy} reference is
 * queried through the API-server service-proxy path via the session client's
 * HTTP stack (auth/TLS carried by that stack — no credential material in the
 * request), while a {@link Endpoint.Direct} URI (the operator-configured
 * {@code clusterpilot.prometheus.*} override) is queried directly with a bare
 * {@link HttpClient}. Each call issues one instant query per metric:
 * {@code GET {base}/api/v1/query?query=…} with a bounded
 * {@link #QUERY_TIMEOUT} (the {@code METRICS_TIMEOUT} discipline).
 *
 * <p>PromQL instant queries (documented per REQ-401.3 "engineer picks the
 * standard instant queries"):
 * <ul>
 *   <li>Pod CPU — {@code sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{container!="",container!="POD"}[5m]))}:
 *       per-pod container CPU usage rate in cores; the pod-level ({@code ""})
 *       and pause ({@code "POD"}) container rows are excluded. A namespace
 *       filter adds a {@code namespace="…"} label matcher.
 *   <li>Pod memory — {@code sum by (namespace, pod) (container_memory_working_set_bytes{container!="",container!="POD"})}:
 *       per-pod working-set bytes (the gauge matching metrics-server memory
 *       semantics), same container exclusions.
 *   <li>Node CPU — {@code sum by (instance) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))}:
 *       per-node non-idle CPU rate in cores (node-exporter).
 *   <li>Node memory — {@code node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes}:
 *       per-node used bytes.
 * </ul>
 *
 * <p>Mapping: each {@code vector} sample becomes a {@link Usage} row —
 * {@code cpuMillicores} is the rate × 1000 rounded like {@code cpuMillis},
 * {@code memoryBytes} the truncated byte count; request/limit fields stay
 * null (they come from the informer join, not Prometheus). A pod present in
 * one metric's vector but absent from the other's (short-lived series)
 * yields a row with the missing side null — the same null semantics as
 * metrics-server rows without a sample. Rows are keyed exactly like
 * {@code MetricsService}'s join maps: {@code "namespace/name"} for pods,
 * {@code "name"} for nodes (node name = the sample's {@code node} label when
 * present, else its {@code instance} label with the scrape port stripped).
 *
 * <p>Every failure degrades to {@link MetricsUnavailableException} — the
 * {@code MetricsService.MetricsUnavailableException} convention the caller
 * turns into {@code UsageReport.unavailable}: malformed JSON, a
 * non-{@code vector} {@code resultType}, an {@code "error"} status, a non-2xx
 * or empty response, an unreachable endpoint, and a query set returning no
 * usage rows at all. Nothing escapes the client as an unchecked error.
 */
@Component
public class PrometheusMetricsClient {

  private static final Logger log = LoggerFactory.getLogger(PrometheusMetricsClient.class);

  /** Deadline for one instant query — the METRICS_TIMEOUT discipline. */
  private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(5);

  /** Instant-query endpoint on every Prometheus API. */
  private static final String QUERY_PATH = "/api/v1/query";

  // The documented PromQL set (see class javadoc). %s is the optional
  // namespace matcher for pod queries.
  private static final String POD_CPU_QUERY =
      "sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{%scontainer!=\"\",container!=\"POD\"}[5m]))";
  private static final String POD_MEMORY_QUERY =
      "sum by (namespace, pod) (container_memory_working_set_bytes{%scontainer!=\"\",container!=\"POD\"})";
  private static final String NODE_CPU_QUERY =
      "sum by (instance) (rate(node_cpu_seconds_total{mode!=\"idle\"}[5m]))";
  private static final String NODE_MEMORY_QUERY =
      "node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes";

  private static final JsonNode EMPTY = KubeJson.MAPPER.createArrayNode();

  /**
   * A resolved Prometheus endpoint — the resolver's output shape, consumed
   * without depending on the resolver implementation (IMPL-prometheus-detect
   * produces the service-proxy reference; the {@code clusterpilot.prometheus.*}
   * override produces the direct URI).
   */
  public sealed interface Endpoint {

    /** In-cluster service, reached through the API-server service proxy. */
    static Endpoint serviceProxy(String namespace, String serviceName, int port) {
      return new ServiceProxy(namespace, serviceName, port);
    }

    /** Operator-configured Prometheus base URI, queried directly. */
    static Endpoint direct(URI baseUri) {
      return new Direct(baseUri);
    }

    /** {@code {namespace, serviceName, port}} of a detected in-cluster service. */
    record ServiceProxy(String namespace, String serviceName, int port) implements Endpoint {}

    /** Base URI of an operator-configured Prometheus (e.g. {@code http://prom:9090}). */
    record Direct(URI baseUri) implements Endpoint {}
  }

  /**
   * A Prometheus read that failed or produced nothing usable — reported to
   * the caller as unavailability, never as an unchecked error (the
   * {@code MetricsService.MetricsUnavailableException} convention).
   */
  public static final class MetricsUnavailableException extends Exception {
    MetricsUnavailableException(String message) {
      super(message);
    }
  }

  /** Bare HTTP stack for {@link Endpoint.Direct} legs — no credential material. */
  private final HttpClient directHttp;

  public PrometheusMetricsClient() {
    // HTTP/1.1: the Prometheus HTTP API is plain HTTP/1.1 — the default
    // HTTP/2-preferred client would lead with an h2c upgrade probe that some
    // HTTP/1.1 servers (and test mocks) never answer.
    this(
        HttpClient.newBuilder()
            .connectTimeout(QUERY_TIMEOUT)
            .version(HttpClient.Version.HTTP_1_1)
            .build());
  }

  PrometheusMetricsClient(HttpClient directHttp) {
    this.directHttp = directHttp;
  }

  /**
   * Pod CPU/memory usage across the cluster, or restricted to
   * {@code namespace}. Keys are {@code "namespace/name"}; a pod missing from
   * one metric's series gets that field null.
   *
   * @throws MetricsUnavailableException the endpoint failed or returned no
   *     usable usage series — degrade to {@code UsageReport.unavailable}
   */
  public Map<String, Usage> podUsage(
      KubernetesClient sessionClient, Endpoint endpoint, String namespace)
      throws MetricsUnavailableException {
    String selector = namespace != null ? "namespace=\"" + namespace + "\"," : "";
    Map<String, Long> cpu = new LinkedHashMap<>();
    Map<String, Long> memory = new LinkedHashMap<>();
    collectPodSamples(
        query(sessionClient, endpoint, POD_CPU_QUERY.formatted(selector)),
        cpu,
        PrometheusMetricsClient::cpuMillis);
    collectPodSamples(
        query(sessionClient, endpoint, POD_MEMORY_QUERY.formatted(selector)),
        memory,
        PrometheusMetricsClient::memoryBytes);
    if (cpu.isEmpty() && memory.isEmpty()) {
      throw new MetricsUnavailableException("Prometheus returned no pod usage series");
    }
    Map<String, Usage> rows = new LinkedHashMap<>();
    cpu.forEach((key, v) -> rows.put(key, podRow(key, v, memory.get(key))));
    memory.forEach((key, v) -> rows.putIfAbsent(key, podRow(key, null, v)));
    return rows;
  }

  /**
   * Node CPU/memory usage. Keys are node names — the sample's {@code node}
   * label, or its {@code instance} label with the scrape port stripped.
   *
   * @throws MetricsUnavailableException the endpoint failed or returned no
   *     usable usage series — degrade to {@code UsageReport.unavailable}
   */
  public Map<String, Usage> nodeUsage(KubernetesClient sessionClient, Endpoint endpoint)
      throws MetricsUnavailableException {
    Map<String, Long> cpu = new LinkedHashMap<>();
    Map<String, Long> memory = new LinkedHashMap<>();
    collectNodeSamples(
        query(sessionClient, endpoint, NODE_CPU_QUERY),
        cpu,
        PrometheusMetricsClient::cpuMillis);
    collectNodeSamples(
        query(sessionClient, endpoint, NODE_MEMORY_QUERY),
        memory,
        PrometheusMetricsClient::memoryBytes);
    if (cpu.isEmpty() && memory.isEmpty()) {
      throw new MetricsUnavailableException("Prometheus returned no node usage series");
    }
    Map<String, Usage> rows = new LinkedHashMap<>();
    cpu.forEach((node, v) -> rows.put(node, nodeRow(node, v, memory.get(node))));
    memory.forEach((node, v) -> rows.putIfAbsent(node, nodeRow(node, null, v)));
    return rows;
  }

  // ---- instant query transport ------------------------------------------------

  /** Normalized HTTP outcome across the two transport stacks. */
  private record HttpResult(int code, String body) {}

  /**
   * One instant query: GET {@code /api/v1/query?query=…} on the resolved
   * endpoint, response parsed down to its {@code data.result} vector.
   * Non-2xx, malformed envelopes, and non-vector results are unavailability.
   */
  private JsonNode query(KubernetesClient sessionClient, Endpoint endpoint, String promql)
      throws MetricsUnavailableException {
    HttpResult result =
        switch (endpoint) {
          case Endpoint.ServiceProxy sp -> viaSessionStack(sessionClient, sp, promql);
          case Endpoint.Direct d -> viaDirectHttp(d, promql);
        };
    if (result.code() / 100 != 2) {
      throw new MetricsUnavailableException(
          "Prometheus query failed (HTTP " + result.code() + ")");
    }
    return parseVector(result.body());
  }

  /**
   * Service-proxy leg: {@code GET {master}/api/v1/namespaces/{ns}/services/
   * {name}:{port}/proxy/api/v1/query?query=…} through the session client's
   * HTTP stack — auth and TLS ride along exactly like the metrics.k8s.io GETs.
   */
  private HttpResult viaSessionStack(
      KubernetesClient client, Endpoint.ServiceProxy sp, String promql)
      throws MetricsUnavailableException {
    String path =
        "api/v1/namespaces/"
            + urlEncode(sp.namespace())
            + "/services/"
            + urlEncode(sp.serviceName())
            + ":"
            + sp.port()
            + "/proxy"
            + QUERY_PATH
            + "?query="
            + urlEncode(promql);
    CompletableFuture<HttpResponse<String>> call;
    try {
      HttpRequest request =
          client
              .getHttpClient()
              .newHttpRequestBuilder()
              .uri(client.getConfiguration().getMasterUrl() + path)
              .build();
      call = client.getHttpClient().sendAsync(request, String.class);
      HttpResponse<String> response;
      try {
        response = call.get(QUERY_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      } catch (TimeoutException e) {
        call.cancel(true); // abandon the still-running request on timeout
        throw e;
      }
      return new HttpResult(response.code(), response.body());
    } catch (TimeoutException e) {
      throw new MetricsUnavailableException("Prometheus query timed out");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MetricsUnavailableException("Prometheus query interrupted");
    } catch (Exception e) {
      log.debug("Prometheus service-proxy query failed: {}", e.toString());
      throw new MetricsUnavailableException("Prometheus query failed: " + e.getMessage());
    }
  }

  /**
   * Override leg: {@code GET {base}/api/v1/query?query=…} on a bare
   * {@link HttpClient} — the operator-configured address carries no
   * credential material.
   */
  private HttpResult viaDirectHttp(Endpoint.Direct direct, String promql)
      throws MetricsUnavailableException {
    URI uri =
        URI.create(
            stripTrailingSlash(direct.baseUri().toString())
                + QUERY_PATH
                + "?query="
                + urlEncode(promql));
    CompletableFuture<java.net.http.HttpResponse<String>> call;
    try {
      java.net.http.HttpRequest request =
          java.net.http.HttpRequest.newBuilder(uri).timeout(QUERY_TIMEOUT).GET().build();
      call = directHttp.sendAsync(request, BodyHandlers.ofString());
      java.net.http.HttpResponse<String> response;
      try {
        response = call.get(QUERY_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
      } catch (TimeoutException e) {
        call.cancel(true); // abandon the still-running request on timeout
        throw e;
      }
      return new HttpResult(response.statusCode(), response.body());
    } catch (TimeoutException e) {
      throw new MetricsUnavailableException("Prometheus query timed out");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new MetricsUnavailableException("Prometheus query interrupted");
    } catch (Exception e) {
      log.debug("Prometheus direct query to {} failed: {}", direct.baseUri(), e.toString());
      throw new MetricsUnavailableException("Prometheus unreachable: " + e.getMessage());
    }
  }

  // ---- vector → Usage mapping -------------------------------------------------

  /**
   * {@code data.result} of a successful instant vector response; everything
   * that isn't a well-formed success envelope is unavailability.
   */
  private static JsonNode parseVector(String body) throws MetricsUnavailableException {
    if (body == null || body.isBlank()) {
      throw new MetricsUnavailableException("Prometheus returned an empty response");
    }
    JsonNode root;
    try {
      root = KubeJson.MAPPER.readTree(body);
    } catch (Exception e) {
      throw new MetricsUnavailableException("Prometheus returned an unreadable response");
    }
    if (root == null || !root.isObject()) {
      throw new MetricsUnavailableException("Prometheus returned an unreadable response");
    }
    JsonNode status = root.get("status");
    if (status != null && !"success".equals(status.asString())) {
      throw new MetricsUnavailableException(
          "Prometheus reported " + root.path("error").asString("an error"));
    }
    JsonNode data = root.get("data");
    JsonNode resultType = data != null ? data.get("resultType") : null;
    if (resultType == null || !"vector".equals(resultType.asString())) {
      throw new MetricsUnavailableException(
          "Prometheus query returned a non-vector resultType");
    }
    JsonNode result = data.get("result");
    return result != null && result.isArray() ? result : EMPTY;
  }

  /** Merge one vector's pod samples ({@code {namespace, pod}} labels) into {@code out}. */
  private static void collectPodSamples(
      JsonNode vector, Map<String, Long> out, ToLongFunction<Double> convert) {
    for (JsonNode sample : vector) {
      String pod = label(sample, "pod");
      Double value = vectorValue(sample);
      if (pod == null || value == null) {
        continue; // unkeyable or unparseable sample — contributes nothing
      }
      out.put(key(label(sample, "namespace"), pod), convert.applyAsLong(value));
    }
  }

  /** Merge one vector's node samples ({@code node}, else {@code instance} label) into {@code out}. */
  private static void collectNodeSamples(
      JsonNode vector, Map<String, Long> out, ToLongFunction<Double> convert) {
    for (JsonNode sample : vector) {
      Double value = vectorValue(sample);
      if (value == null) {
        continue;
      }
      String node = label(sample, "node");
      if (node == null) {
        // node-exporter series carry only `instance` (host:port) — strip the
        // scrape port so the key matches the Node object's name.
        String instance = label(sample, "instance");
        if (instance == null) {
          continue;
        }
        int colon = instance.lastIndexOf(':');
        node = colon > 0 ? instance.substring(0, colon) : instance;
      }
      out.put(node, convert.applyAsLong(value));
    }
  }

  /** The instant vector's {@code [timestamp, "value"]} sample value; null when malformed. */
  private static Double vectorValue(JsonNode sample) {
    JsonNode value = sample.get("value");
    if (value == null || !value.isArray() || value.size() < 2 || !value.get(1).isString()) {
      return null;
    }
    try {
      double v = Double.parseDouble(value.get(1).asString());
      return Double.isFinite(v) ? v : null;
    } catch (NumberFormatException e) {
      return null;
    }
  }

  private static String label(JsonNode sample, String name) {
    JsonNode metric = sample.get("metric");
    JsonNode label = metric != null ? metric.get(name) : null;
    return label != null && label.isString() ? label.asString() : null;
  }

  /** cpuMillicores: cores × 1000, rounded like {@code MetricsService.cpuMillis}. */
  private static long cpuMillis(double cores) {
    return Math.round(cores * 1000d);
  }

  /** memoryBytes: byte count truncated like {@code Quantity.getAmountInBytes(q).longValue()}. */
  private static long memoryBytes(double bytes) {
    return (long) bytes;
  }

  private static Usage podRow(String key, Long cpuMillis, Long memoryBytes) {
    int slash = key.indexOf('/');
    String namespace = slash > 0 ? key.substring(0, slash) : null;
    String name = slash >= 0 ? key.substring(slash + 1) : key;
    return new Usage(namespace, name, cpuMillis, memoryBytes, null, null, null, null);
  }

  private static Usage nodeRow(String node, Long cpuMillis, Long memoryBytes) {
    return new Usage(null, node, cpuMillis, memoryBytes, null, null, null, null);
  }

  /** Same key convention as {@code MetricsService.key(namespace, name)}. */
  private static String key(String namespace, String name) {
    return (namespace == null ? "" : namespace) + "/" + name;
  }

  private static String stripTrailingSlash(String base) {
    String s = base;
    while (s.endsWith("/")) {
      s = s.substring(0, s.length() - 1);
    }
    return s;
  }

  private static String urlEncode(String s) {
    return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
  }
}
