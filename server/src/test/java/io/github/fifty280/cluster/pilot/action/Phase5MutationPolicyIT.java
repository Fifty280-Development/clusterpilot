package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.model.ClusterConnection;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.HttpUrl;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * REQ-404 — the phase-5 close-out mirror of {@code Phase4MutationPolicyIT}
 * (REQ-309) and {@code Phase3MutationPolicyIT} (REQ-210.1): an enumerated
 * endpoint matrix proving the REST surface phase 5 touches preserves the
 * existing mutation-policy and credential-boundary semantics — no
 * production code changes; a failing leg becomes a FIX task, not a patch
 * here.
 *
 * <p><b>Surface inventory — phase 5 adds NO new REST routes.</b> That is a
 * deliberate inventory, not an omission: the whole phase-5 REST surface is
 * the two pre-existing metrics routes with a new Prometheus code path
 * behind them:
 *
 * <ul>
 *   <li>{@code GET /api/clusters/{ctx}/metrics/pods[?namespace=…]} — the
 *       route is unchanged since REQ-012.1; REQ-401.* added the fallback
 *       behind it (metrics.k8s.io probe → Prometheus resolve → PromQL
 *       instant queries). Prometheus reads are GETs on the Prometheus
 *       endpoint — either the API-server service-proxy path on the session
 *       client's own authenticated stack (in-cluster detection) or a bare
 *       JDK {@code HttpClient} against an operator override URL — never a
 *       mutating call and never a request under {@code /api/clusters/**}.
 *   <li>{@code GET /api/clusters/{ctx}/metrics/nodes} — same treatment.
 * </ul>
 *
 * <p><b>Matrix legs asserted.</b>
 *
 * <ul>
 *   <li>Metrics GETs are plain reads: {@code 200} on open, protected-locked,
 *       and read-only connections with no {@code X-Unlock-Grant}; a presented
 *       grant changes nothing on a safe method.
 *   <li>No mutating leg was admitted: POST/PUT/PATCH/DELETE on both metrics
 *       routes answer the uniform {@code 405} method-mismatch — the
 *       interceptor never even runs because handler lookup throws first —
 *       identical on every protection level. The gate itself is proven live
 *       by the control leg on a real mutating route
 *       ({@link #the_mutation_policy_gate_still_fires_on_real_mutating_routes}).
 *   <li>Usage responses — including Prometheus-sourced ones (service-proxy
 *       and external-override legs) — carry zero credential material: no
 *       kubeconfig bytes, tokens, or credential-shaped fields, just labels
 *       and quantities.
 *   <li>External Prometheus traffic carries no session credentials at all:
 *       every recorded request to the override address is a GET with no
 *       {@code Authorization} header (the resolver/client deliberately use
 *       a bare HTTP stack for non-API-server hosts).
 * </ul>
 *
 * <p><b>Wiring.</b> The real {@code FileSystemCredentialSource} reads an
 * ambient kubeconfig whose user tokens embed {@code MARKER-…-secret-token}
 * canaries so every response body and every outbound request header can be
 * scanned for credential material. {@code cluster} is a plain CRUD mock —
 * no metrics.k8s.io, no Prometheus service (the explicit-unavailable leg).
 * {@code prom} pairs the same CRUD dispatcher with a PromQL-stub dispatcher
 * and a detectable {@code monitoring/prometheus-server:9090} service.
 * {@code direct} is a standalone mock Prometheus reached only via the
 * {@code clusterpilot.prometheus.urls.promext} override — the external-endpoint
 * leg.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class Phase5MutationPolicyIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  /** Ambient contexts on {@link #cluster} — every protection level. */
  private static final List<String> POLICY_CONTEXTS = List.of("ro", "locked", "open");

  private static KubernetesMockServer cluster;
  private static KubernetesClient admin;

  private static KubernetesMockServer prom;
  private static PrometheusQueryDispatcher promQueries;

  /**
   * The external-override Prometheus: a real JDK {@code HttpServer} rather
   * than the fabric8 mock, because the resolver's bare {@code externalHttp}
   * client leads with an HTTP/2 h2c upgrade probe that the fabric8
   * MockWebServer never answers (the query client deliberately pins
   * HTTP/1.1 for this reason; the probe client does not — a real
   * HTTP/1.1 Prometheus ignores the upgrade and answers normally).
   */
  private static HttpServer direct;
  private static final Map<String, String> directStubs = new ConcurrentHashMap<>();
  private static final List<DirectRequest> directRequests =
      Collections.synchronizedList(new ArrayList<>());

  /** One recorded request to {@link #direct}. */
  private record DirectRequest(String method, String path, String authorization) {}

  private static Path ambientFile;
  private static Path storeDir;

  @BeforeAll
  static void startClusters() {
    cluster = startMockServer();
    admin = cluster.createClient();

    // A detectable Prometheus behind the CRUD dispatcher: the service-proxy
    // query path is stubbed per PromQL metric token, everything else (the
    // service GETs detection makes, informer lists/watches) is real CRUD.
    promQueries = new PrometheusQueryDispatcher();
    prom =
        new KubernetesMockServer(
            new Context(), new MockWebServer(), new LinkedHashMap<>(), promQueries, false);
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
  }

  @AfterAll
  static void stopClusters() {
    admin.close();
    shutdownQuietly(cluster);
    shutdownQuietly(prom);
    if (direct != null) {
      direct.stop(0);
    }
  }

  @DynamicPropertySource
  static void storePaths(DynamicPropertyRegistry registry) throws IOException {
    // Keep the store and the ambient kubeconfig out of the developer's real
    // ~/.kube and ~/.clusterpilot (the test-local yml pins both at /nonexistent).
    Path fixture = Files.createTempDirectory("phase5-policy-it");
    ambientFile = fixture.resolve("ambient.yaml");
    storeDir = fixture.resolve("saved");
    registry.add("clusterpilot.kubeconfig-path", ambientFile::toString);
    registry.add("clusterpilot.kubeconfigs-path", storeDir::toString);

    // The external-override leg: a standalone JDK HttpServer started here
    // so its address can be registered as the per-context override. It
    // records every request (method, path, Authorization header) so the
    // test can prove no session credential crosses to a non-API-server
    // host.
    direct = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    direct.createContext(
        "/",
        exchange -> {
          String path = exchange.getRequestURI().getPath();
          String query = exchange.getRequestURI().getRawQuery();
          directRequests.add(
              new DirectRequest(
                  exchange.getRequestMethod(),
                  exchange.getRequestURI().toString(),
                  exchange.getRequestHeaders().getFirst("Authorization")));
          String body = "unstubbed request: " + path;
          int code = 404;
          if ("/api/v1/query".equals(path) && query != null) {
            for (Map.Entry<String, String> stub : directStubs.entrySet()) {
              if (query.contains(stub.getKey())) {
                body = stub.getValue();
                code = 200;
                break;
              }
            }
          } else if ("/-/healthy".equals(path)) {
            body = "OK";
            code = 200;
          }
          byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(code, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    direct.start();
    registry.add(
        "clusterpilot.prometheus.urls.promext",
        () -> "http://127.0.0.1:" + direct.getAddress().getPort() + "/");
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  @BeforeEach
  void connectAll() throws IOException {
    // The ambient file is (re)written before every connect so the credential
    // source never reads a stale document.
    Files.writeString(ambientFile, ambientKubeconfig());
    promQueries.reset();
    directStubs.clear();
    directRequests.clear();
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
  }

  @AfterEach
  void disconnectAll() {
    for (ClusterConnection conn : connections.connections()) {
      try {
        connections.disconnect(conn.context());
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
  }

  // ---------------------------------------------------------------- fixtures

  /**
   * Ambient contexts {@code ro}/{@code locked}/{@code open}/{@code promext}
   * on {@link #cluster} and {@code prom} on {@link #prom}. User tokens carry
   * {@code MARKER-…-secret-token} canaries so response bodies (and outbound
   * request headers) can be scanned for credential material.
   */
  private static String ambientKubeconfig() {
    Map<String, String> contextToServer =
        Map.of(
            "ro", cluster.url("/"),
            "locked", cluster.url("/"),
            "open", cluster.url("/"),
            "promext", cluster.url("/"),
            "prom", prom.url("/"));
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : contextToServer.keySet()) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(contextToServer.get(ctx)).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
    }
    doc.append("users:\n");
    for (String ctx : contextToServer.keySet()) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: MARKER-").append(ctx).append("-secret-token\n");
    }
    doc.append("contexts:\n");
    for (String ctx : contextToServer.keySet()) {
      doc.append("- name: ").append(ctx).append('\n')
          .append("  context:\n")
          .append("    cluster: ").append(ctx).append("-cluster\n")
          .append("    user: ").append(ctx).append("-user\n");
    }
    doc.append("current-context: open\n");
    return doc.toString();
  }

  /**
   * CRUD dispatcher plus a Prometheus instant-query stub, copied from
   * {@code MetricsServiceIT}: requests whose path contains
   * {@code /proxy/api/v1/query} (service-proxy leg) or {@code /api/v1/query}
   * (direct leg) are answered from a PromQL-metric-token → JSON-vector map;
   * {@code /-/healthy} answers 200 (the override reachability probe);
   * everything else falls through to the real CRUD store. Every request is
   * recorded so tests can inspect the transport the Prometheus read used.
   */
  private static final class PrometheusQueryDispatcher extends Dispatcher {

    private final KubernetesCrudDispatcher crud = new KubernetesCrudDispatcher();
    private final Map<String, String> stubs = new ConcurrentHashMap<>();
    private final List<RecordedRequest> requests =
        Collections.synchronizedList(new ArrayList<>());

    void onQuery(String metricToken, String jsonVector) {
      stubs.put(metricToken, jsonVector);
    }

    void reset() {
      stubs.clear();
      requests.clear();
    }

    List<RecordedRequest> requests() {
      return requests;
    }

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      requests.add(request);
      String path = request.getPath() != null ? request.getPath() : "";
      if (path.contains("/api/v1/query")) {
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
      if (path.equals("/-/healthy")) {
        return new MockResponse().setResponseCode(200).setBody("OK");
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

  /** Pod CPU rate vector answered by the {@code prom} cluster's service proxy. */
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

  /** External-override pod vectors — the canary names differ so the source is unambiguous. */
  private static final String EXT_POD_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-x","pod":"web-ext"},"value":[1763937600,"0.5"]}
      ]}}""";
  private static final String EXT_POD_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-x","pod":"web-ext"},"value":[1763937600,"52428800"]}
      ]}}""";

  // ------------------------------------------------------------- api calls

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<String> metrics(String context, String kind) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/metrics/" + kind),
        HttpMethod.GET,
        null,
        String.class);
  }

  private ResponseEntity<String> metrics(String context, String kind, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/metrics/" + kind),
        HttpMethod.GET,
        new HttpEntity<>(headers),
        String.class);
  }

  private ResponseEntity<String> mutate(HttpMethod method, String context, String kind) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/metrics/" + kind),
        method,
        new HttpEntity<>(Map.of()),
        String.class);
  }

  private void connect(String context) {
    connections.connect(new ConnectRequest(context, ProtectionState.OPEN));
  }

  private String unlock(String context) throws Exception {
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/unlock"),
            HttpMethod.POST,
            null,
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = MAPPER.readTree(response.getBody()).get("grant").asString();
    assertThat(grant).isNotBlank();
    return grant;
  }

  /** The probe mutation on a mapped mutating route — the policy-gate control. */
  private ResponseEntity<String> deleteConfigMap(String context, String name, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/kinds/configmaps/ns/" + name + "/delete"),
        HttpMethod.POST,
        new HttpEntity<>(Map.of(), headers),
        String.class);
  }

  private static void configMap(String name) {
    admin
        .configMaps()
        .inNamespace("ns")
        .resource(
            new io.fabric8.kubernetes.api.model.ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace("ns")
                .endMetadata()
                .addToData("k", "v")
                .build())
        .createOr(NonDeletingOperation::patch);
  }

  // ------------------------------------------------------------- scans

  /**
   * The credential-material contract for every metrics response: labels and
   * quantities only — no kubeconfig bytes, tokens, credential field names,
   * or marker canaries. {@code reason} strings name sources (e.g.
   * "metrics.k8s.io not served") — never credentials.
   */
  private static void assertNoCredentialMaterial(String description, String body) {
    if (body == null) {
      return;
    }
    assertThat(body)
        .as("%s must carry no kubeconfig/credential material", description)
        .doesNotContain(
            "MARKER",
            "secret-token",
            "apiVersion",
            "certificate-authority-data",
            "client-key-data",
            "client-certificate-data",
            "example.com",
            "users:",
            "clusters:");
  }

  // ------------------------------------------------------------- REQ-404

  /**
   * The first matrix row (TDD guidance): a metrics GET is a plain read —
   * {@code 200} on an open connection with no {@code X-Unlock-Grant}. The
   * cluster serves no metrics API, so the body is the graceful-degradation
   * {@code UsageReport} ({@code available:false} + a reason); the contract
   * under test is status + shape, not availability.
   */
  @Test
  void metrics_reads_need_no_grant_on_any_protection_level() throws Exception {
    for (String ctx : POLICY_CONTEXTS) {
      for (String kind : List.of("pods", "nodes")) {
        ResponseEntity<String> response = metrics(ctx, kind);
        assertThat(response.getStatusCode())
            .as("GET metrics/%s on a %s connection is a plain read (body: %s)",
                kind, ctx, response.getBody())
            .isEqualTo(HttpStatus.OK);
        JsonNode report = MAPPER.readTree(response.getBody());
        assertThat(report.get("context").asString()).isEqualTo(ctx);
        assertThat(report.get("kind").asString()).isEqualTo(kind);
        assertThat(report.has("available")).isTrue();
        assertNoCredentialMaterial("metrics/" + kind + " on " + ctx, response.getBody());
      }
    }

    // A presented grant changes nothing on a safe method — the metrics
    // reads never consult it.
    HttpHeaders headers = new HttpHeaders();
    headers.set(GRANT_HEADER, "any-token");
    assertThat(metrics("locked", "pods", "any-token").getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /**
   * No mutating leg was admitted on the metrics routes: POST/PUT/PATCH/DELETE
   * on both routes answer the uniform {@code 405} method mismatch — the
   * handler lookup throws {@code HttpRequestMethodNotSupportedException}
   * before {@link MutationPolicyInterceptor} can even run, so the verdict is
   * identical under every protection level (and identical to a ghost
   * context — no existence oracle). Prometheus reads behind the route are
   * GETs on the Prometheus endpoint; there is no mutating path that could
   * reach cluster state.
   */
  @Test
  void mutating_methods_have_no_route_leg_on_the_metrics_routes() {
    for (String ctx : POLICY_CONTEXTS) {
      for (String kind : List.of("pods", "nodes")) {
        for (HttpMethod method :
            List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
          ResponseEntity<String> denied = mutate(method, ctx, kind);
          assertThat(denied.getStatusCode())
              .as("%s %s on %s answers the uniform 405 — no mutating leg exists",
                  method, kind, ctx)
              .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
          assertNoCredentialMaterial(
              method + " metrics/" + kind + " on " + ctx, denied.getBody());
        }
      }
    }
  }

  /**
   * The negative control proving the gate is real: the same interceptor
   * path scope still denies a real mutating route — {@code read_only} on
   * {@code ro}, {@code locked} on {@code locked} without a grant, granted
   * on {@code locked} with a live unlock, admitted on {@code open}. If a
   * mutating verb on the metrics routes were ever admitted (the
   * counterfactual this matrix guards against), the 405 legs above would
   * go red — this leg proves the denial machinery itself is live, so the
   * 405s are a method-mismatch verdict, not an absent gate. (The
   * counterfactual was exercised during development: asserting 200 for
   * POST metrics/pods went red at 405.)
   */
  @Test
  void the_mutation_policy_gate_still_fires_on_real_mutating_routes() throws Exception {
    configMap("cm-ro");
    configMap("cm-locked");
    configMap("cm-open");

    ResponseEntity<String> denied = deleteConfigMap("ro", "cm-ro", null);
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("read_only");
    assertNoCredentialMaterial("read_only denial", denied.getBody());

    denied = deleteConfigMap("locked", "cm-locked", null);
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("locked");

    String grant = unlock("locked");
    assertThat(deleteConfigMap("locked", "cm-locked", grant).getStatusCode())
        .isEqualTo(HttpStatus.OK);
    assertThat(deleteConfigMap("open", "cm-open", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /**
   * The Prometheus-sourced leg: metrics.k8s.io absent but a detectable
   * in-cluster Prometheus answers the service-proxy queries — the same
   * {@code UsageReport} surface ({@code available:true}, PromQL-derived
   * rows), and the body carries labels and quantities only: no kubeconfig
   * bytes, tokens, or credential-shaped fields.
   */
  @Test
  void prometheus_sourced_usage_reports_carry_no_credential_material() throws Exception {
    connect("prom");
    promQueries.onQuery("container_cpu_usage_seconds_total", PROM_POD_CPU_VECTOR);
    promQueries.onQuery("container_memory_working_set_bytes", PROM_POD_MEM_VECTOR);
    promQueries.onQuery("node_cpu_seconds_total", PROM_NODE_CPU_VECTOR);
    promQueries.onQuery("node_memory_MemTotal_bytes", PROM_NODE_MEM_VECTOR);

    ResponseEntity<String> pods = metrics("prom", "pods");
    assertThat(pods.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode podReport = MAPPER.readTree(pods.getBody());
    assertThat(podReport.get("available").asBoolean()).isTrue();
    JsonNode webProm = null;
    for (JsonNode item : podReport.get("items")) {
      if ("web-prom".equals(item.get("name").asString())) {
        webProm = item;
      }
    }
    assertThat(webProm).as("the Prometheus-sourced usage row").isNotNull();
    assertThat(webProm.get("cpuMillicores").asLong()).isEqualTo(700L);
    assertThat(webProm.get("memoryBytes").asLong()).isEqualTo(104857600L);
    assertNoCredentialMaterial("Prometheus-sourced pods report", pods.getBody());

    ResponseEntity<String> nodes = metrics("prom", "nodes");
    assertThat(nodes.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode nodeReport = MAPPER.readTree(nodes.getBody());
    assertThat(nodeReport.get("available").asBoolean()).isTrue();
    assertNoCredentialMaterial("Prometheus-sourced nodes report", nodes.getBody());
  }

  /**
   * The external-override leg: {@code promext} resolves to an operator-
   * configured Prometheus address. Every request that address receives is
   * a GET on {@code /api/v1/query} (or the {@code /-/healthy} reachability
   * probe) carrying <em>no</em> {@code Authorization} header — session
   * bearer tokens must never cross to a non-API-server host (the REQ-404
   * credential boundary). The report body is labels and quantities only.
   */
  @Test
  void external_prometheus_reads_are_bare_gets_with_no_credentials() throws Exception {
    connect("promext");
    directStubs.put("container_cpu_usage_seconds_total", EXT_POD_CPU_VECTOR);
    directStubs.put("container_memory_working_set_bytes", EXT_POD_MEM_VECTOR);

    ResponseEntity<String> pods = metrics("promext", "pods");
    assertThat(pods.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode report = MAPPER.readTree(pods.getBody());
    assertThat(report.get("available").asBoolean())
        .as("external-override report (body: %s)", pods.getBody())
        .isTrue();
    assertThat(report.get("items").toString()).contains("web-ext");
    assertNoCredentialMaterial("external-override pods report", pods.getBody());

    assertThat(directRequests)
        .as("the override was probed and queried — traffic recorded")
        .isNotEmpty()
        .allSatisfy(
            request -> {
              assertThat(request.method())
                  .as("Prometheus reads are GETs only — no mutating path")
                  .isEqualTo("GET");
              assertThat(
                      request.path().startsWith("/api/v1/query")
                          || request.path().startsWith("/-/healthy"))
                  .as("only the query API and the health probe are touched (path: %s)",
                      request.path())
                  .isTrue();
              assertThat(request.authorization())
                  .as("no session bearer token crosses to a non-API-server host")
                  .isNull();
            });
  }

  /** An unknown context is a flat {@code 404} — the inherited contract. */
  @Test
  void unknown_context_is_a_flat_404() {
    for (String kind : List.of("pods", "nodes")) {
      ResponseEntity<String> miss = metrics("ghost", kind);
      assertThat(miss.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
      assertNoCredentialMaterial("404 on metrics/" + kind, miss.getBody());
    }
  }

  /**
   * The sweep: every metrics response body this suite produces — degraded,
   * Prometheus-sourced, external-override, denial, 405, 404 — is scanned
   * for kubeconfig bytes, credential stanzas, and the {@code MARKER}
   * canaries embedded in the ambient kubeconfig's user tokens.
   */
  @Test
  void response_bodies_carry_no_credential_material() throws Exception {
    for (String ctx : POLICY_CONTEXTS) {
      for (String kind : List.of("pods", "nodes")) {
        ResponseEntity<String> report = metrics(ctx, kind);
        assertThat(report.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertNoCredentialMaterial("metrics/" + kind + " on " + ctx, report.getBody());
      }
    }

    connect("prom");
    promQueries.onQuery("container_cpu_usage_seconds_total", PROM_POD_CPU_VECTOR);
    promQueries.onQuery("container_memory_working_set_bytes", PROM_POD_MEM_VECTOR);
    assertNoCredentialMaterial("prometheus pods report", metrics("prom", "pods").getBody());

    // Error bodies describe failures — never credential material.
    assertNoCredentialMaterial(
        "405 body", mutate(HttpMethod.POST, "open", "pods").getBody());
    assertNoCredentialMaterial("404 body", metrics("ghost", "pods").getBody());
  }
}
