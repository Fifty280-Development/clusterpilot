package io.github.fifty280.cluster.pilot.metrics;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.APIResourceBuilder;
import io.fabric8.kubernetes.api.model.APIResourceListBuilder;
import io.fabric8.kubernetes.api.model.NodeBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.metrics.v1beta1.ContainerMetricsBuilder;
import io.fabric8.kubernetes.api.model.metrics.v1beta1.NodeMetricsBuilder;
import io.fabric8.kubernetes.api.model.metrics.v1beta1.NodeMetricsListBuilder;
import io.fabric8.kubernetes.api.model.metrics.v1beta1.PodMetricsBuilder;
import io.fabric8.kubernetes.api.model.metrics.v1beta1.PodMetricsListBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.ServerRequest;
import io.fabric8.mockwebserver.ServerResponse;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.HttpUrl;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-012.1 — per-cluster metrics-server availability + CPU/memory usage for
 * pods and nodes via {@code GET /api/clusters/{ctx}/metrics/pods|nodes}.
 *
 * <p>Two mock API servers cover both gate branches:
 * <ul>
 *   <li>{@code bare} (context {@code bare}) — a plain CRUD dispatcher with no
 *       {@code metrics.k8s.io} serving: the endpoint must report
 *       {@code available:false} explicitly, never an HTTP error.
 *   <li>{@code metrics} (context {@code ctx}) — a mixed dispatcher whose
 *       {@code /apis/metrics.k8s.io/v1beta1*} expectations serve discovery
 *       and usage payloads, while CRUD still hosts the pod/node fixtures the
 *       informer cache supplies for the requests/limits join.
 *   <li>{@code prom} (contexts {@code prom}, {@code bad}) — REQ-401.4 source
 *       priority: no metrics.k8s.io, but a detectable in-cluster Prometheus
 *       whose service-proxy query path a stub dispatcher answers per PromQL
 *       metric token. {@code bad} carries a per-context URL override
 *       pointing nowhere — an explicit unavailable, never a silent fallback.
 * </ul>
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "clusterpilot.prometheus.urls.bad=http://127.0.0.1:1/")
@ActiveProfiles("local")
class MetricsServiceIT {

  /** Cluster without a metrics API or Prometheus — both probes must fail. */
  private static KubernetesMockServer bare;
  /** Cluster serving metrics.k8s.io v1beta1 through explicit expectations. */
  private static KubernetesMockServer metrics;
  /**
   * Cluster whose metrics.k8s.io support appears mid-test — proves a failed
   * probe isn't latched for the session's lifetime.
   */
  private static KubernetesMockServer late;
  /**
   * Cluster serving no metrics.k8s.io but a detectable in-cluster Prometheus
   * ({@code monitoring/prometheus-server:9090}) whose service-proxy query
   * path is stubbed by {@link #promDispatcher} — the REQ-401.4 fallback leg.
   */
  private static KubernetesMockServer prom;
  private static PrometheusProxyDispatcher promDispatcher;

  @BeforeAll
  static void startClusters() {
    bare = startMockServer();

    Map<ServerRequest, Queue<ServerResponse>> responses = new LinkedHashMap<>();
    metrics =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            responses,
            new KubernetesMixedDispatcher(responses),
            false);
    metrics.init();

    // No expectations yet: metrics.k8s.io requests fall through to the CRUD
    // dispatcher (a non-2xx, like `bare`) until the test installs them.
    Map<ServerRequest, Queue<ServerResponse>> lateResponses = new LinkedHashMap<>();
    late =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            lateResponses,
            new KubernetesMixedDispatcher(lateResponses),
            false);
    late.init();

    // REQ-401.4: a Prometheus-only cluster — no metrics.k8s.io served (the
    // probe 404s through CRUD), but a detectable in-cluster Prometheus whose
    // service-proxy query path the test stubs per PromQL metric token.
    promDispatcher = new PrometheusProxyDispatcher();
    prom =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            new LinkedHashMap<>(),
            promDispatcher,
            false);
    prom.init();
    try (KubernetesClient promAdmin = prom.createClient()) {
      promAdmin
          .services()
          .inNamespace("monitoring")
          .resource(
              new ServiceBuilder()
                  .withNewMetadata()
                  .withName("prometheus-server")
                  .withNamespace("monitoring")
                  .endMetadata()
                  .withNewSpec()
                  .addNewPort()
                  .withName("http")
                  .withPort(9090)
                  .endPort()
                  .endSpec()
                  .build())
          .create();
    }

    // metrics.k8s.io v1beta1 discovery: pods + nodes resources served.
    metrics
        .expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1")
        .andReturn(
            200,
            new APIResourceListBuilder()
                .withGroupVersion("metrics.k8s.io/v1beta1")
                .withResources(
                    new APIResourceBuilder()
                        .withName("pods")
                        .withKind("PodMetrics")
                        .withNamespaced(true)
                        .build(),
                    new APIResourceBuilder()
                        .withName("nodes")
                        .withKind("NodeMetrics")
                        .withNamespaced(false)
                        .build())
                .build())
        .always();

    metrics
        .expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1/pods")
        .andReturn(
            200,
            new PodMetricsListBuilder()
                .withItems(
                    new PodMetricsBuilder()
                        .withNewMetadata()
                        .withName("web")
                        .withNamespace("team-a")
                        .endMetadata()
                        .withTimestamp("2026-11-13T12:00:00Z")
                        .withContainers(
                            new ContainerMetricsBuilder()
                                .withName("app")
                                .withUsage(
                                    Map.of(
                                        "cpu", new Quantity("250m"),
                                        "memory", new Quantity("128Mi")))
                                .build(),
                            new ContainerMetricsBuilder()
                                .withName("sidecar")
                                .withUsage(
                                    Map.of(
                                        "cpu", new Quantity("100m"),
                                        "memory", new Quantity("64Mi")))
                                .build())
                        .build())
                .build())
        .always();

    metrics
        .expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1/namespaces/team-a/pods")
        .andReturn(
            200,
            new PodMetricsListBuilder()
                .withItems(
                    new PodMetricsBuilder()
                        .withNewMetadata()
                        .withName("web")
                        .withNamespace("team-a")
                        .endMetadata()
                        .withContainers(
                            new ContainerMetricsBuilder()
                                .withName("app")
                                .withUsage(
                                    Map.of(
                                        "cpu", new Quantity("250m"),
                                        "memory", new Quantity("128Mi")))
                                .build(),
                            new ContainerMetricsBuilder()
                                .withName("sidecar")
                                .withUsage(
                                    Map.of(
                                        "cpu", new Quantity("100m"),
                                        "memory", new Quantity("64Mi")))
                                .build())
                        .build())
                .build())
        .always();

    metrics
        .expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1/nodes")
        .andReturn(
            200,
            new NodeMetricsListBuilder()
                .withItems(
                    new NodeMetricsBuilder()
                        .withNewMetadata()
                        .withName("node-a")
                        .endMetadata()
                        .withUsage(
                            Map.of(
                                "cpu", new Quantity("2"),
                                "memory", new Quantity("4Gi")))
                        .build())
                .build())
        .always();
  }

  @AfterAll
  static void stopClusters() {
    shutdownQuietly(metrics);
    shutdownQuietly(late);
    shutdownQuietly(prom);
    shutdownQuietly(bare);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(
              new ContextInfo("ctx", metrics.url("/"), true),
              new ContextInfo("bare", bare.url("/"), false),
              new ContextInfo("late", late.url("/"), false),
              new ContextInfo("prom", prom.url("/"), false),
              // Same cluster as "prom" — the per-context override must win
              // over its detectable service (and fails: nothing on :1).
              new ContextInfo("bad", prom.url("/"), false));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return switch (contextName) {
            case "ctx" ->
                Optional.of(
                    kubeconfigYaml("ctx", metrics.url("/")).getBytes(StandardCharsets.UTF_8));
            case "bare" ->
                Optional.of(
                    kubeconfigYaml("bare", bare.url("/")).getBytes(StandardCharsets.UTF_8));
            case "late" ->
                Optional.of(
                    kubeconfigYaml("late", late.url("/")).getBytes(StandardCharsets.UTF_8));
            case "prom", "bad" ->
                Optional.of(
                    kubeconfigYaml(contextName, prom.url("/")).getBytes(StandardCharsets.UTF_8));
            default -> Optional.empty();
          };
        }
      };
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;

  private KubernetesClient metricsAdmin;
  private KubernetesClient promAdmin;

  @BeforeEach
  void connectClusters() {
    metricsAdmin = metrics.createClient();
    promAdmin = prom.createClient();
    promDispatcher.reset();
    connect("ctx");
  }

  @AfterEach
  void tearDown() {
    metricsAdmin.close();
    promAdmin.close();
    disconnect("ctx");
    disconnect("bare");
    disconnect("late");
    disconnect("prom");
    disconnect("bad");
  }

  private void connect(String context) {
    rest.postForEntity(
        url("/api/clusters/" + context + "/connect"), Map.of("protection", "OPEN"), String.class);
  }

  private void disconnect(String context) {
    try {
      rest.postForEntity(url("/api/clusters/" + context + "/disconnect"), null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private JsonNode usage(String context, String kind, String namespace) {
    String path = "/api/clusters/" + context + "/metrics/" + kind;
    if (namespace != null) {
      path += "?namespace=" + namespace;
    }
    ResponseEntity<JsonNode> response = rest.getForEntity(url(path), JsonNode.class);
    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET %s -> 2xx, never an error (body: %s)", path, response.getBody())
        .isTrue();
    return response.getBody();
  }

  private static JsonNode itemNamed(JsonNode report, String name) {
    return StreamSupport.stream(report.get("items").spliterator(), false)
        .filter(i -> name.equals(i.get("name").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no usage item named " + name + " in " + report));
  }

  /** Waits until the endpoint reports a usage item for {@code name}. */
  private JsonNode usageAwaitingItem(String kind, String namespace, String name) {
    return usageAwaitingItem("ctx", kind, namespace, name);
  }

  /** Waits until the endpoint reports a usage item for {@code name} on {@code context}. */
  private JsonNode usageAwaitingItem(String context, String kind, String namespace, String name) {
    return usageAwaiting(
        context, kind, namespace, i -> name.equals(i.get("name").asString()), name);
  }

  /** Waits until {@code context}'s report holds a usage item matching {@code predicate}. */
  private JsonNode usageAwaiting(
      String context,
      String kind,
      String namespace,
      java.util.function.Predicate<JsonNode> predicate,
      String description) {
    JsonNode[] report = new JsonNode[1];
    await(
        description + " for " + kind + " on " + context,
        Duration.ofSeconds(15),
        () -> {
          report[0] = usage(context, kind, namespace);
          return StreamSupport.stream(report[0].get("items").spliterator(), false)
              .anyMatch(predicate);
        });
    return report[0];
  }

  // ------------------------------------------------------- Prometheus fixtures

  /**
   * CRUD dispatcher plus a Prometheus service-proxy stub: requests to
   * {@code …/services/{name}:{port}/proxy/api/v1/query?query=…} are answered
   * from a PromQL-metric-token → JSON-vector map; everything else — pods,
   * nodes, services, informer watches — goes to the real CRUD store so the
   * {@code prom} cluster's detection and cache joins behave like a live one.
   */
  private static final class PrometheusProxyDispatcher extends Dispatcher {

    private final KubernetesCrudDispatcher crud = new KubernetesCrudDispatcher();
    private final Map<String, String> stubs = new ConcurrentHashMap<>();

    void onQuery(String metricToken, String jsonVector) {
      stubs.put(metricToken, jsonVector);
    }

    void reset() {
      stubs.clear();
    }

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      String path = request.getPath() != null ? request.getPath() : "";
      if (path.contains("/proxy/api/v1/query")) {
        HttpUrl url = HttpUrl.parse("http://localhost" + path);
        String query = url != null ? url.queryParameter("query") : null;
        for (Map.Entry<String, String> stub : stubs.entrySet()) {
          if (query != null && query.contains(stub.getKey())) {
            return new MockResponse()
                .setResponseCode(200)
                .setHeader("Content-Type", "application/json")
                .setBody(stub.getValue());
          }
        }
        return new MockResponse().setResponseCode(404).setBody("unstubbed PromQL: " + query);
      }
      return crud.dispatch(request);
    }

    @Override
    public void shutdown() {
      crud.shutdown();
    }

    @Override
    public void releaseResources() {
      crud.releaseResources();
    }
  }

  /** Pod CPU rate vector for the {@code prom} cluster: web-prom = 0.7 cores. */
  private static final String PROM_POD_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-p","pod":"web-prom"},"value":[1763937600,"0.7"]}
      ]}}""";

  /** Pod memory vector for {@code prom}: web-prom = 100Mi working set. */
  private static final String PROM_POD_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-p","pod":"web-prom"},"value":[1763937600,"104857600"]}
      ]}}""";

  /** Node CPU rate vector for {@code prom}: node-p = 4.0 non-idle cores. */
  private static final String PROM_NODE_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"instance":"node-p:9100"},"value":[1763937600,"4.0"]}
      ]}}""";

  /** Node used-memory vector for {@code prom}: node-p = 16Gi. */
  private static final String PROM_NODE_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"instance":"node-p:9100"},"value":[1763937600,"17179869184"]}
      ]}}""";

  /**
   * Sentinel vectors for the both-present leg — values (9900m / 9Gi) that
   * must never surface while metrics.k8s.io is served. The PromQL strings
   * duplicate {@code PrometheusMetricsClient}'s private queries verbatim so
   * the exact {@code ?query=…} expectation path matches.
   */
  private static final String PROM_POD_CPU_QL =
      "sum by (namespace, pod) (rate(container_cpu_usage_seconds_total{container!=\"\",container!=\"POD\"}[5m]))";
  private static final String PROM_POD_MEM_QL =
      "sum by (namespace, pod) (container_memory_working_set_bytes{container!=\"\",container!=\"POD\"})";

  private static final String SENTINEL_POD_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-a","pod":"web"},"value":[1763937600,"9.9"]}
      ]}}""";
  private static final String SENTINEL_POD_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-a","pod":"web"},"value":[1763937600,"9663676416"]}
      ]}}""";

  /** The service-proxy instant-query path on {@code metrics}, query-encoded like the client. */
  private static String proxyQueryPath(String promql) {
    return "/api/v1/namespaces/monitoring/services/prometheus-server:9090/proxy/api/v1/query?query="
        + URLEncoder.encode(promql, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /** Registers an exact-path expectation returning a raw JSON body on a mixed-dispatcher mock. */
  private static void expectJson(KubernetesMockServer server, String path, String body) {
    try {
      server
          .expect()
          .get()
          .withPath(path)
          .andReturn(200, KubeJson.MAPPER.readTree(body))
          .always();
    } catch (Exception e) {
      throw new AssertionError("could not stage canned JSON for " + path, e);
    }
  }

  // ------------------------------------------------------------------ tests

  @Test
  void unavailable_when_metrics_api_absent() {
    rest.postForEntity(
        url("/api/clusters/bare/connect"), Map.of("protection", "OPEN"), String.class);

    JsonNode pods = usage("bare", "pods", null);
    assertThat(pods.get("context").asString()).isEqualTo("bare");
    assertThat(pods.get("kind").asString()).isEqualTo("pods");
    assertThat(pods.get("available").asBoolean()).isFalse();
    assertThat(pods.get("reason").asString()).isNotBlank();
    assertThat(pods.get("items")).isEmpty();

    JsonNode nodes = usage("bare", "nodes", null);
    assertThat(nodes.get("available").asBoolean()).isFalse();
    assertThat(nodes.get("items")).isEmpty();
  }

  // ------------------------------------------------------------ REQ-401.4 legs

  /**
   * REQ-401.4 — Prometheus fallback, pods: metrics.k8s.io absent but a
   * detectable in-cluster Prometheus answers → the same {@code UsageReport}
   * surface ({@code available:true}, PromQL-derived usage), and the
   * requests/limits join still applied from the informer cache.
   */
  @Test
  void prometheus_serves_pod_usage_when_metrics_server_absent() {
    connect("prom");
    promDispatcher.onQuery("container_cpu_usage_seconds_total", PROM_POD_CPU_VECTOR);
    promDispatcher.onQuery("container_memory_working_set_bytes", PROM_POD_MEM_VECTOR);
    promAdmin
        .pods()
        .inNamespace("team-p")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("web-prom")
                .withNamespace("team-p")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .withNewResources()
                .addToRequests("cpu", new Quantity("500m"))
                .addToRequests("memory", new Quantity("256Mi"))
                .addToLimits("cpu", new Quantity("1"))
                .addToLimits("memory", new Quantity("512Mi"))
                .endResources()
                .endContainer()
                .endSpec()
                .build())
        .create();

    // Wait for the informer-joined row — a pre-sync report could carry the
    // usage-only leftover row (null requests/limits) for the same pod.
    JsonNode report =
        usageAwaiting(
            "prom",
            "pods",
            null,
            i -> "web-prom".equals(i.get("name").asString()) && i.hasNonNull("cpuRequestMillicores"),
            "joined usage item web-prom");
    assertThat(report.get("available").asBoolean()).isTrue();
    assertThat(report.get("context").asString()).isEqualTo("prom");

    JsonItem item = new JsonItem(itemNamed(report, "web-prom"));
    assertThat(item.json().get("namespace").asString()).isEqualTo("team-p");
    assertThat(item.cpuMillicores()).isEqualTo(700L); // 0.7 cores
    assertThat(item.memoryBytes()).isEqualTo(104857600L); // 100Mi
    // The informer join applies to Prometheus-sourced rows identically.
    assertThat(item.cpuRequestMillicores()).isEqualTo(500L);
    assertThat(item.cpuLimitMillicores()).isEqualTo(1000L);
    assertThat(item.memoryRequestBytes()).isEqualTo(256L * 1024 * 1024);
    assertThat(item.memoryLimitBytes()).isEqualTo(512L * 1024 * 1024);
  }

  /** REQ-401.4 — Prometheus fallback, nodes: instance labels join onto Node objects. */
  @Test
  void prometheus_serves_node_usage_when_metrics_server_absent() {
    connect("prom");
    promDispatcher.onQuery("node_cpu_seconds_total", PROM_NODE_CPU_VECTOR);
    promDispatcher.onQuery("node_memory_MemTotal_bytes", PROM_NODE_MEM_VECTOR);
    promAdmin
        .nodes()
        .resource(
            new NodeBuilder()
                .withNewMetadata()
                .withName("node-p")
                .endMetadata()
                .withNewStatus()
                .withAllocatable(
                    Map.of("cpu", new Quantity("8"), "memory", new Quantity("32Gi")))
                .withCapacity(Map.of("cpu", new Quantity("8"), "memory", new Quantity("32Gi")))
                .endStatus()
                .build())
        .create();

    JsonNode report =
        usageAwaiting(
            "prom",
            "nodes",
            null,
            i -> "node-p".equals(i.get("name").asString()) && i.hasNonNull("cpuLimitMillicores"),
            "joined usage item node-p");
    assertThat(report.get("available").asBoolean()).isTrue();

    JsonItem item = new JsonItem(itemNamed(report, "node-p"));
    assertThat(item.cpuMillicores()).isEqualTo(4000L); // 4.0 non-idle cores
    assertThat(item.memoryBytes()).isEqualTo(16L * 1024 * 1024 * 1024); // 16Gi used
    // allocatable joined from the informer cache, like metrics-server rows
    assertThat(item.cpuLimitMillicores()).isEqualTo(8000L);
    assertThat(item.memoryLimitBytes()).isEqualTo(32L * 1024 * 1024 * 1024);
  }

  /**
   * REQ-401.4 — priority leg: a detectable Prometheus on a cluster that also
   * serves metrics.k8s.io must never be consulted. The service exists (so
   * detection would resolve) and the service-proxy path is stubbed with
   * sentinel values (9900m / 9Gi) — the report must carry the metrics-server
   * fixture's 350m / 192Mi, proving both the winner and that nothing merged.
   */
  @Test
  void metrics_server_wins_when_prometheus_also_detectable() {
    metricsAdmin
        .services()
        .inNamespace("monitoring")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("prometheus-server")
                .withNamespace("monitoring")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withName("http")
                .withPort(9090)
                .endPort()
                .endSpec()
                .build())
        .create();
    // If the fallback were consulted, the sentinel values would surface.
    expectJson(metrics, proxyQueryPath(PROM_POD_CPU_QL), SENTINEL_POD_CPU_VECTOR);
    expectJson(metrics, proxyQueryPath(PROM_POD_MEM_QL), SENTINEL_POD_MEM_VECTOR);

    JsonNode report = usageAwaitingItem("pods", null, "web");
    assertThat(report.get("available").asBoolean()).isTrue();

    JsonItem item = new JsonItem(itemNamed(report, "web"));
    assertThat(item.cpuMillicores())
        .as("metrics-server's 250m + 100m — not the Prometheus sentinel 9900m")
        .isEqualTo(350L);
    assertThat(item.memoryBytes()).isEqualTo(192L * 1024 * 1024);
    assertThat(report.get("items"))
        .as("no Prometheus-sourced (sentinel) row may appear at all")
        .allSatisfy(i -> assertThat(i.get("cpuMillicores").asLong()).isNotEqualTo(9900L));
  }

  /**
   * REQ-401.4 — a configured-but-unreachable Prometheus override is an
   * explicit {@code unavailable} (the resolver's {@code OverrideUnreachable}
   * surfaced through the report) — never a silent fallback to the detectable
   * service on the same cluster, never an HTTP error.
   */
  @Test
  void unreachable_prometheus_override_reports_explicit_unavailable() {
    connect("bad");

    JsonNode report = usage("bad", "pods", null);
    assertThat(report.get("available").asBoolean()).isFalse();
    assertThat(report.get("items")).isEmpty();
    assertThat(report.get("reason").asString())
        .contains("127.0.0.1:1") // the configured override address
        .containsIgnoringCase("unreachable");
  }

  /**
   * A failed probe must not latch for the session's lifetime — a
   * {@link io.github.fifty280.cluster.pilot.cluster.ClusterSession} survives reconnects
   * ({@code attachClient}), and metrics-server may appear after the first
   * call. Only a positive discovery result is cached: a metrics-less cluster
   * re-probes (one 404'd GET) each request.
   */
  @Test
  void failed_probe_is_reverified_and_positive_result_is_cached() {
    rest.postForEntity(
        url("/api/clusters/late/connect"), Map.of("protection", "OPEN"), String.class);

    // Transient state: metrics.k8s.io absent — the probe fails.
    assertThat(usage("late", "pods", null).get("available").asBoolean()).isFalse();

    // metrics-server "installed": one-shot discovery, steady list responses.
    late.expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1")
        .andReturn(
            200,
            new APIResourceListBuilder()
                .withGroupVersion("metrics.k8s.io/v1beta1")
                .withResources(
                    new APIResourceBuilder()
                        .withName("pods")
                        .withKind("PodMetrics")
                        .withNamespaced(true)
                        .build(),
                    new APIResourceBuilder()
                        .withName("nodes")
                        .withKind("NodeMetrics")
                        .withNamespaced(false)
                        .build())
                .build())
        .times(1);
    late.expect()
        .get()
        .withPath("/apis/metrics.k8s.io/v1beta1/pods")
        .andReturn(200, new PodMetricsListBuilder().build())
        .always();

    // The negative result was not cached — this call re-probes and finds the
    // API now served (consuming the one-shot discovery response).
    JsonNode report = usage("late", "pods", null);
    assertThat(report.get("available").asBoolean())
        .as("a failed probe is re-verified, not latched for the session")
        .isTrue();

    // The positive result IS cached: the one-shot discovery response is spent,
    // so a re-probe would fall back to the CRUD dispatcher (non-2xx). A second
    // success can only mean no re-probe happened.
    assertThat(usage("late", "pods", null).get("available").asBoolean())
        .as("a positive probe result stays cached for the session")
        .isTrue();
  }

  @Test
  void pod_usage_summed_and_joined_with_requests_limits() {
    metricsAdmin
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("web")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .withNewResources()
                .addToRequests("cpu", new Quantity("500m"))
                .addToRequests("memory", new Quantity("256Mi"))
                .addToLimits("cpu", new Quantity("1"))
                .addToLimits("memory", new Quantity("512Mi"))
                .endResources()
                .endContainer()
                .addNewContainer()
                .withName("sidecar")
                .withImage("envoy")
                .endContainer()
                .endSpec()
                .build())
        .create();

    JsonNode report = usageAwaitingItem("pods", null, "web");
    assertThat(report.get("available").asBoolean()).isTrue();
    assertThat(report.get("context").asString()).isEqualTo("ctx");

    JsonItem item = new JsonItem(itemNamed(report, "web"));
    assertThat(item.json().get("namespace").asString()).isEqualTo("team-a");
    // 250m + 100m across the two containers
    assertThat(item.cpuMillicores()).isEqualTo(350L);
    // 128Mi + 64Mi
    assertThat(item.memoryBytes()).isEqualTo(192L * 1024 * 1024);
    // requests/limits joined from the pod's resource payload (informer cache)
    assertThat(item.cpuRequestMillicores()).isEqualTo(500L);
    assertThat(item.cpuLimitMillicores()).isEqualTo(1000L);
    assertThat(item.memoryRequestBytes()).isEqualTo(256L * 1024 * 1024);
    assertThat(item.memoryLimitBytes()).isEqualTo(512L * 1024 * 1024);
  }

  @Test
  void pod_without_metrics_reports_null_usage_but_requests_limits() {
    metricsAdmin
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("quiet")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .withNewResources()
                .addToRequests("cpu", new Quantity("100m"))
                .addToRequests("memory", new Quantity("64Mi"))
                .endResources()
                .endContainer()
                .endSpec()
                .build())
        .create();

    JsonNode report = usageAwaitingItem("pods", "team-a", "quiet");

    JsonItem item = new JsonItem(itemNamed(report, "quiet"));
    assertThat(item.json().hasNonNull("cpuMillicores"))
        .as("no metrics sample -> null usage, not an error")
        .isFalse();
    assertThat(item.cpuRequestMillicores()).isEqualTo(100L);
    assertThat(item.memoryRequestBytes()).isEqualTo(64L * 1024 * 1024);
    assertThat(item.json().hasNonNull("cpuLimitMillicores")).isFalse();
  }

  @Test
  void node_usage_vs_allocatable() {
    metricsAdmin
        .nodes()
        .resource(
            new NodeBuilder()
                .withNewMetadata()
                .withName("node-a")
                .endMetadata()
                .withNewStatus()
                .withAllocatable(
                    Map.of("cpu", new Quantity("8"), "memory", new Quantity("32Gi")))
                .withCapacity(Map.of("cpu", new Quantity("8"), "memory", new Quantity("32Gi")))
                .endStatus()
                .build())
        .create();

    JsonNode report = usageAwaitingItem("nodes", null, "node-a");
    assertThat(report.get("available").asBoolean()).isTrue();

    JsonItem item = new JsonItem(itemNamed(report, "node-a"));
    assertThat(item.json().hasNonNull("namespace")).isFalse();
    assertThat(item.cpuMillicores()).isEqualTo(2000L);
    assertThat(item.memoryBytes()).isEqualTo(4L * 1024 * 1024 * 1024);
    // nodes have no requests/limits — the bar's ceiling is allocatable
    assertThat(item.cpuLimitMillicores()).isEqualTo(8000L);
    assertThat(item.memoryLimitBytes()).isEqualTo(32L * 1024 * 1024 * 1024);
  }

  @Test
  void namespace_filter_uses_namespaced_metrics_path() {
    // Unique names — the shared mock CRUD store spans all tests in the class.
    metricsAdmin
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("nsf-a")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .build())
        .create();
    metricsAdmin
        .pods()
        .inNamespace("team-b")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("nsf-b")
                .withNamespace("team-b")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .build())
        .create();

    JsonNode report = usageAwaitingItem("pods", "team-a", "nsf-a");
    assertThat(
            StreamSupport.stream(report.get("items").spliterator(), false)
                .allMatch(i -> "team-a".equals(i.get("namespace").asString())))
        .as("namespace filter narrows both metrics and resource items")
        .isTrue();
  }

  @Test
  void unknown_context_returns_404() {
    ResponseEntity<String> response =
        rest.getForEntity(url("/api/clusters/nope/metrics/pods"), String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  /** Typed accessors over one usage item's JSON. */
  private record JsonItem(JsonNode json) {
    private static Long num(JsonNode node, String field) {
      return node.hasNonNull(field) ? node.get(field).asLong() : null;
    }

    Long cpuMillicores() {
      return num(json(), "cpuMillicores");
    }

    Long memoryBytes() {
      return num(json(), "memoryBytes");
    }

    Long cpuRequestMillicores() {
      return num(json(), "cpuRequestMillicores");
    }

    Long cpuLimitMillicores() {
      return num(json(), "cpuLimitMillicores");
    }

    Long memoryRequestBytes() {
      return num(json(), "memoryRequestBytes");
    }

    Long memoryLimitBytes() {
      return num(json(), "memoryLimitBytes");
    }
  }
}
