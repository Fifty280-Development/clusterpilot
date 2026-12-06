package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.HttpUrl;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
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
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-404 — hosted-mode per-user scoping across the metrics endpoint
 * family, the {@code Phase4EndpointScopingIT} (REQ-309) /
 * {@code Phase2EndpointScopingIT} (REQ-107.3) mirror for phase 5.
 *
 * <p><b>Surface inventory — phase 5 adds NO new REST routes.</b> That is a
 * deliberate inventory, not an omission: the whole phase-5 REST surface is
 * the two pre-existing metrics routes — {@code GET
 * /api/clusters/{ctx}/metrics/pods} and {@code GET
 * /api/clusters/{ctx}/metrics/nodes} — with the REQ-401.* Prometheus code
 * path behind them. Prometheus reads are GETs on the Prometheus endpoint
 * (service-proxy on the session client's stack, or a bare JDK client on an
 * override URL), never new {@code /api/clusters/**} routes and never
 * mutating calls — so the scoping contract under test is the one already
 * enforced by {@link ClusterAuthorizationInterceptor} + the security
 * filter chain:
 *
 * <ul>
 *   <li>Same-owner leg — principal A reads own connection's metrics:
 *       {@code 200} with a {@code UsageReport} (here a Prometheus-sourced
 *       one, exercising the whole new code path end to end under hosted).
 *   <li>Cross-owner leg — B's reads of A's context answer the flat
 *       {@code 404} the visibility interceptor produces for an invisible
 *       context — identical to a ghost context, so existence is not
 *       leaked; mutating verbs answer the same uniform verdict a ghost
 *       context gets (a method mismatch reaches neither), again no
 *       oracle.
 *   <li>Unauthenticated leg — the security filter answers {@code 401} on
 *       the safe reads and {@code 403} on mutating verbs before any
 *       controller or interceptor runs.
 *   <li>Body scan — every response (usage reports, error bodies) carries
 *       no kubeconfig bytes, tokens, credential stanzas, or vault fields
 *       ({@code ciphertext}/{@code nonce}).
 * </ul>
 *
 * <p>Fixture principals follow {@code Phase4EndpointScopingIT}:
 * {@code user-a} ({@code groups=[team-x]}) holds the vault kubeconfig
 * whose {@code a-prom-ctx} context points at {@code clusterA} — a mock API
 * server with a detectable {@code monitoring/prometheus-server:9090}
 * service whose service-proxy query path a stub dispatcher answers, so the
 * same-owner leg scans a genuinely Prometheus-sourced usage report.
 * Fixture kubeconfigs embed {@code MARKER-…} credential material so every
 * response body can be scanned for leaks.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class Phase5EndpointScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;
  private static KubernetesClient clientA;
  private static PrometheusQueryDispatcher promDispatcher;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    registry.add(
        "clusterpilot.hosted.vault.key",
        () -> Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add("clusterpilot.hosted.authorization-cache-ttl", () -> "500ms");
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:phase5-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    promDispatcher = new PrometheusQueryDispatcher();
    clusterA =
        new KubernetesMockServer(
            new Context(), new MockWebServer(), new LinkedHashMap<>(), promDispatcher, false);
    clusterA.init();
    clientA = clusterA.createClient();
    clientA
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

  @AfterAll
  static void stopAll() {
    clientA.close();
    shutdownQuietly(clusterA);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;

  /** Disconnects to run after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();

  @BeforeEach
  void clean() {
    // Join tables first — they FK into admin_clusters.
    jdbc.update("DELETE FROM admin_cluster_subjects");
    jdbc.update("DELETE FROM admin_cluster_groups");
    jdbc.update("DELETE FROM admin_clusters");
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
    promDispatcher.reset();
  }

  @AfterEach
  void tearDown() {
    for (Runnable disconnect : disconnects) {
      disconnect.run();
    }
    disconnects.clear();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  // ---------------------------------------------------------------- tokens

  private static HttpHeaders userAHeaders() {
    return bearer(USER_A, Map.of("groups", List.of("team-x")));
  }

  private static HttpHeaders userBHeaders() {
    return bearer(USER_B, Map.of("groups", List.of("team-y")));
  }

  private static HttpHeaders bearer(String subject, Map<String, Object> claims) {
    HttpHeaders headers = new HttpHeaders();
    headers.add("Authorization", "Bearer " + oidc.bearerToken(subject, claims));
    return headers;
  }

  // ------------------------------------------------------------- fixtures

  /**
   * A parseable kubeconfig declaring one context per name, all pointing at
   * {@code serverUrl}, with {@code marker} embedded in the user token and —
   * for {@code fullCredentials} fixtures — the certificate stanzas, so
   * response bodies can be scanned for leaks.
   */
  private static String kubeconfig(
      String marker, String serverUrl, boolean fullCredentials, String... contexts) {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(serverUrl).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
      if (fullCredentials) {
        doc.append("    certificate-authority-data: ").append(marker).append("-ca\n");
      }
    }
    doc.append("users:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: ").append(marker).append("-secret-token\n");
      if (fullCredentials) {
        doc.append("    client-key-data: ").append(marker).append("-key\n")
            .append("    client-certificate-data: ").append(marker).append("-cert\n");
      }
    }
    doc.append("contexts:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append('\n')
          .append("  context:\n")
          .append("    cluster: ").append(ctx).append("-cluster\n")
          .append("    user: ").append(ctx).append("-user\n");
    }
    doc.append("current-context: ").append(contexts[0]).append('\n');
    return doc.toString();
  }

  /**
   * CRUD dispatcher plus a Prometheus instant-query stub (the
   * {@code MetricsServiceIT} pattern): {@code …/proxy/api/v1/query?query=…}
   * is answered from a PromQL-metric-token → JSON-vector map; everything
   * else — the service GETs detection makes, informer lists/watches — is
   * the real CRUD store.
   */
  private static final class PrometheusQueryDispatcher extends Dispatcher {

    private final KubernetesCrudDispatcher crud = new KubernetesCrudDispatcher();
    private final Map<String, String> stubs = new ConcurrentHashMap<>();
    private final List<RecordedRequest> requests =
        java.util.Collections.synchronizedList(new ArrayList<>());

    void onQuery(String metricToken, String jsonVector) {
      stubs.put(metricToken, jsonVector);
    }

    void reset() {
      stubs.clear();
      requests.clear();
    }

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      requests.add(request);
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

  private static final String PROM_POD_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-p","pod":"web-prom"},"value":[1763937600,"0.7"]}
      ]}}""";

  private static final String PROM_POD_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"namespace":"team-p","pod":"web-prom"},"value":[1763937600,"104857600"]}
      ]}}""";

  private static final String PROM_NODE_CPU_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"instance":"node-p:9100"},"value":[1763937600,"4.0"]}
      ]}}""";

  private static final String PROM_NODE_MEM_VECTOR =
      """
      {"status":"success","data":{"resultType":"vector","result":[
        {"metric":{"instance":"node-p:9100"},"value":[1763937600,"17179869184"]}
      ]}}""";

  // ------------------------------------------------------------- api calls

  private ResponseEntity<String> upload(HttpHeaders headers, String name, String kubeconfig) {
    HttpHeaders multipart = new HttpHeaders();
    if (headers != null) {
      multipart.putAll(headers);
    }
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    return restTemplate.postForEntity(
        api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        api(path), method, new HttpEntity<>(body, headers), String.class);
  }

  private ResponseEntity<String> metrics(HttpHeaders headers, String context, String kind) {
    return request(
        headers, HttpMethod.GET, "/api/clusters/" + context + "/metrics/" + kind, null);
  }

  private ResponseEntity<String> connect(HttpHeaders headers, String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    return request(headers, HttpMethod.POST, "/api/clusters/" + context + "/connect", body);
  }

  private void connectAndTrack(HttpHeaders headers, String context, String protection) {
    assertThat(connect(headers, context, protection).getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(
        () ->
            request(headers, HttpMethod.POST, "/api/clusters/" + context + "/disconnect", null));
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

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
            "ciphertext",
            "nonce",
            "example.com",
            "users:",
            "clusters:");
  }

  private void uploadPromFixture() {
    // Connectable fixture → fullCredentials=false (insecure-skip-tls-verify
    // keeps the client build free of marker-certificate decoding); the token
    // still carries the MARKER canary for body scans.
    assertThat(
            upload(
                    userAHeaders(),
                    "a-metrics",
                    kubeconfig("MARKER-a", clusterA.url("/"), false, "a-prom-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
  }

  private void stubPrometheus() {
    promDispatcher.onQuery("container_cpu_usage_seconds_total", PROM_POD_CPU_VECTOR);
    promDispatcher.onQuery("container_memory_working_set_bytes", PROM_POD_MEM_VECTOR);
    promDispatcher.onQuery("node_cpu_seconds_total", PROM_NODE_CPU_VECTOR);
    promDispatcher.onQuery("node_memory_MemTotal_bytes", PROM_NODE_MEM_VECTOR);
  }

  // ------------------------------------------------------------- REQ-404

  /**
   * Every phase-5 surface requires an authenticated principal under
   * hosted — the security filter answers {@code 401} on the safe metrics
   * reads and {@code 403} on mutating verbs before any controller or
   * interceptor runs.
   */
  @Test
  void unauthenticated_metrics_requests_are_denied() {
    for (String kind : List.of("pods", "nodes")) {
      ResponseEntity<String> denied = metrics(null, "a-prom-ctx", kind);
      assertThat(denied.getStatusCode())
          .as("GET metrics/%s must require authentication", kind)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
      assertNoCredentialMaterial("unauth GET metrics/" + kind, denied.getBody());
    }

    // Mutating verbs are denied at the security layer as 403 — they never
    // reach the point where a 405 method-mismatch could exist.
    for (HttpMethod method :
        List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
      ResponseEntity<String> denied =
          request(null, method, "/api/clusters/a-prom-ctx/metrics/pods", Map.of());
      assertThat(denied.getStatusCode())
          .as("%s metrics/pods must be denied to anonymous callers", method)
          .isEqualTo(HttpStatus.FORBIDDEN);
      assertNoCredentialMaterial("unauth " + method + " metrics/pods", denied.getBody());
    }
  }

  /**
   * Same-owner leg: A uploads a vault kubeconfig, connects {@code OPEN}
   * on {@code a-prom-ctx}, and reads both metrics routes — a Prometheus-
   * sourced {@code UsageReport} ({@code available:true}, PromQL-derived
   * rows), labels and quantities only.
   */
  @Test
  void same_owner_reads_own_connection_metrics() throws Exception {
    HttpHeaders a = userAHeaders();
    uploadPromFixture();
    connectAndTrack(a, "a-prom-ctx", "OPEN");
    stubPrometheus();

    ResponseEntity<String> pods = metrics(a, "a-prom-ctx", "pods");
    assertThat(pods.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode podReport = MAPPER.readTree(pods.getBody());
    assertThat(podReport.get("context").asString()).isEqualTo("a-prom-ctx");
    assertThat(podReport.get("available").asBoolean()).isTrue();
    assertThat(podReport.get("items").toString()).contains("web-prom");
    assertNoCredentialMaterial("A's Prometheus-sourced pods report", pods.getBody());

    ResponseEntity<String> nodes = metrics(a, "a-prom-ctx", "nodes");
    assertThat(nodes.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(nodes.getBody()).get("available").asBoolean()).isTrue();
    assertNoCredentialMaterial("A's Prometheus-sourced nodes report", nodes.getBody());
  }

  /**
   * Cross-owner leg: A's context is invisible to B — invisible == unknown.
   * GETs on {@code a-prom-ctx}'s metrics answer the flat {@code 404} the
   * visibility interceptor produces, identical to a ghost context's 404 —
   * existence is not leaked. Mutating verbs get the uniform method
   * mismatch (no handler exists), again identical to the ghost answer —
   * no oracle either way.
   */
  @Test
  void cross_owner_metrics_reads_leak_nothing() {
    HttpHeaders a = userAHeaders();
    HttpHeaders b = userBHeaders();
    uploadPromFixture();
    connectAndTrack(a, "a-prom-ctx", "OPEN");

    for (String kind : List.of("pods", "nodes")) {
      ResponseEntity<String> denied = metrics(b, "a-prom-ctx", kind);
      assertThat(denied.getStatusCode())
          .as("B's read of A's metrics/%s is a flat 404 — invisible == unknown", kind)
          .isEqualTo(HttpStatus.NOT_FOUND);
      ResponseEntity<String> ghost = metrics(b, "ghost-ctx", kind);
      assertThat(ghost.getStatusCode())
          .as("a truly-unknown context answers identically — no existence oracle")
          .isEqualTo(denied.getStatusCode());
      assertNoCredentialMaterial("B's 404 on metrics/" + kind, denied.getBody());
      // The denial carries B's own requested path only — nothing of A's
      // vault contents, context payload, or credential markers.
      assertThat(denied.getBody() == null ? "" : denied.getBody())
          .doesNotContain("MARKER-a", "a-metrics");
    }

    // Mutating verbs: a ghost and an invisible-but-live context answer
    // identically (the method mismatch fires before either interceptor).
    for (HttpMethod method :
        List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
      ResponseEntity<String> onA =
          request(b, method, "/api/clusters/a-prom-ctx/metrics/pods", Map.of());
      ResponseEntity<String> onGhost =
          request(b, method, "/api/clusters/ghost-ctx/metrics/pods", Map.of());
      assertThat(onA.getStatusCode())
          .as("%s on A's context answers exactly the ghost-context verdict (%s)",
              method, onGhost.getStatusCode())
          .isEqualTo(onGhost.getStatusCode())
          .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
      assertNoCredentialMaterial("B's " + method + " verdict", onA.getBody());
    }

    // A's own reads are untouched by B's probes.
    assertThat(metrics(a, "a-prom-ctx", "pods").getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  /**
   * No mutating leg exists on the metrics routes under hosted either: even
   * the owner gets the uniform {@code 405} — the method mismatch fires in
   * handler lookup before {@link ClusterAuthorizationInterceptor} runs —
   * identical for visible, invisible, and ghost contexts.
   */
  @Test
  void mutating_verbs_have_no_route_leg_on_the_metrics_routes() {
    HttpHeaders a = userAHeaders();
    uploadPromFixture();
    connectAndTrack(a, "a-prom-ctx", "OPEN");

    for (String kind : List.of("pods", "nodes")) {
      for (HttpMethod method :
          List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
        assertThat(
                request(a, method, "/api/clusters/a-prom-ctx/metrics/" + kind, Map.of())
                    .getStatusCode())
            .as("%s metrics/%s on the owner's context answers the uniform 405", method, kind)
            .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
      }
    }
  }

  /**
   * The dedicated credential-material sweep: with a marker-laden vault
   * fixture live, every metrics-family response — the Prometheus-sourced
   * usage reports and the cross-owner/unauthenticated error bodies alike —
   * carries labels and quantities only. No kubeconfig bytes, no credential
   * stanzas, no vault fields.
   */
  @Test
  void response_bodies_carry_no_credential_material() throws Exception {
    HttpHeaders a = userAHeaders();
    uploadPromFixture();
    connectAndTrack(a, "a-prom-ctx", "OPEN");
    stubPrometheus();

    ResponseEntity<String> pods = metrics(a, "a-prom-ctx", "pods");
    assertThat(pods.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertNoCredentialMaterial("A's pods report", pods.getBody());
    ResponseEntity<String> nodes = metrics(a, "a-prom-ctx", "nodes");
    assertThat(nodes.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertNoCredentialMaterial("A's nodes report", nodes.getBody());

    // The usage-report shape — exactly {context, kind, available, reason,
    // items}, each item only identity + quantity fields.
    JsonNode report = MAPPER.readTree(pods.getBody());
    List<String> fields = new ArrayList<>();
    report.propertyNames().forEach(fields::add);
    assertThat(fields)
        .containsExactlyInAnyOrder("context", "kind", "available", "reason", "items");
    for (JsonNode item : report.get("items")) {
      List<String> itemFields = new ArrayList<>();
      item.propertyNames().forEach(itemFields::add);
      assertThat(itemFields)
          .containsExactlyInAnyOrder(
              "namespace",
              "name",
              "cpuMillicores",
              "memoryBytes",
              "cpuRequestMillicores",
              "cpuLimitMillicores",
              "memoryRequestBytes",
              "memoryLimitBytes");
    }

    // Error bodies are metadata only.
    ResponseEntity<String> denied = metrics(userBHeaders(), "a-prom-ctx", "pods");
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertNoCredentialMaterial("cross-owner 404", denied.getBody());
    assertNoCredentialMaterial(
        "unauthenticated 401", metrics(null, "a-prom-ctx", "pods").getBody());
  }
}
