package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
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
 * REQ-210.2 — hosted-mode per-user scoping across the endpoint families
 * phase 3 added, the {@code Phase2EndpointScopingIT} (REQ-107.3) mirror:
 *
 * <ul>
 *   <li>user B on user A's context ({@code a-ctx}) — every phase-3 scoped
 *       read → flat {@code 404} (invisible == unknown), same as every
 *       phase-1/2 family;
 *   <li>user A on the same paths — the reads answer normally;
 *   <li>saved-config CRUD is owner-scoped app state: B cannot list, get,
 *       delete, or launch A's configs — existence is not leaked;
 *   <li>launch is unavailable under hosted like every pf op —
 *       {@code PortForwardService} is {@code @Profile("local")} → 404,
 *       never a 500;
 *   <li>unauthenticated callers → 401 on all of it;
 *   <li>the WS {@code logs} channel fan-in carries grant rules identical
 *       to {@code exec} (REQ-107.2 / {@code LogChannelPolicy}): a
 *       workload-source subscribe on a protected context is denied
 *       without {@code params.grant}, denied with a bogus grant, admitted
 *       with a live unlock grant; read-only denies unconditionally;
 *       pod-source subscriptions stay plain reads; and a subscribe naming
 *       another principal's context is denied before any policy check.
 * </ul>
 *
 * <p>The saved-config write legs are ungated per-owner app state in both
 * profiles — the mutation gate applies to launch (REQ-206.2 design,
 * approved in {@code REVIEW-saved-pf-rest}); under hosted launch is a
 * flat 404 regardless. See the divergence note in {@code
 * Phase3MutationPolicyIT}'s javadoc.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class Phase3EndpointScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static final Instant SINCE = Instant.parse("2026-11-15T10:00:00Z");

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;
  private static KubernetesMockServer clusterB;
  private static KubernetesClient clientA;
  private static KubernetesClient clientB;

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
        () -> "jdbc:h2:mem:phase3-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    // Mixed dispatcher on A's cluster: explicit /log expectations serve
    // the histogram leg while CRUD handles the fixtures (WorkloadLogIT
    // pattern). B's cluster only feeds visibility checks — plain CRUD.
    Map<io.fabric8.mockwebserver.ServerRequest, Queue<io.fabric8.mockwebserver.ServerResponse>>
        responses = new LinkedHashMap<>();
    clusterA =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            responses,
            new KubernetesMixedDispatcher(responses),
            false);
    clusterA.init();
    clusterB =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            new LinkedHashMap<>(),
            new io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher(),
            false);
    clusterB.start();
    clientA = clusterA.createClient();
    clientB = clusterB.createClient();
  }

  @AfterAll
  static void stopAll() {
    clientA.close();
    clientB.close();
    shutdownQuietly(clusterA);
    shutdownQuietly(clusterB);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;
  @Autowired ClusterConnectionManager connections;

  /** Disconnects to run after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();
  private final List<WsTestClient> sockets = new ArrayList<>();

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM user_kubeconfigs");
    jdbc.update("DELETE FROM saved_port_forwards");
    visibleContexts.invalidateAll();
  }

  @AfterEach
  void tearDown() {
    for (Runnable disconnect : disconnects) {
      disconnect.run();
    }
    disconnects.clear();
    for (WsTestClient socket : sockets) {
      try {
        socket.close();
      } catch (IOException ignored) {
      }
    }
    sockets.clear();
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

  private static String token(String subject, Map<String, Object> claims) {
    return oidc.bearerToken(subject, claims);
  }

  // ------------------------------------------------------------- api calls

  private void upload(HttpHeaders headers, String name, String kubeconfigYaml) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add(
        "file",
        new ByteArrayResource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)) {
          @Override
          public String getFilename() {
            return "kubeconfig.yaml";
          }
        });
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
  }

  private void connectAndTrack(HttpHeaders headers, String context) {
    connectAndTrack(headers, context, null);
  }

  private void connectAndTrack(HttpHeaders headers, String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/connect"),
            HttpMethod.POST,
            new HttpEntity<>(body, headers),
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(
        () ->
            restTemplate.exchange(
                api("/api/clusters/" + context + "/disconnect"),
                HttpMethod.POST,
                new HttpEntity<>(headers),
                String.class));
  }

  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        api(path), method, new HttpEntity<>(body, headers), String.class);
  }

  private String unlock(HttpHeaders headers, String context) throws Exception {
    ResponseEntity<String> response =
        request(headers, HttpMethod.POST, "/api/clusters/" + context + "/unlock", null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = MAPPER.readTree(response.getBody()).get("grant").asString();
    assertThat(grant).isNotBlank();
    return grant;
  }

  private static Map<String, Object> configBody(String name, String context) {
    return Map.of(
        "name", name,
        "context", context,
        "kind", "pod",
        "namespace", "pf",
        "target", "p1",
        "remotePort", 8080);
  }

  // ------------------------------------------------------------- fixtures

  private static void pod(String ns, String name, Map<String, String> labels) {
    var pod =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .withLabels(labels)
            .endMetadata()
            .withNewSpec()
            .addNewContainer()
            .withName("app")
            .withImage("img")
            .endContainer()
            .endSpec()
            .build();
    var status = new io.fabric8.kubernetes.api.model.PodStatus();
    var condition = new io.fabric8.kubernetes.api.model.PodCondition();
    condition.setType("Ready");
    condition.setStatus("True");
    status.setConditions(List.of(condition));
    status.setPhase("Running");
    pod.setStatus(status);
    clientA.pods().inNamespace(ns).resource(pod).createOr(NonDeletingOperation::patch);
  }

  /** The histogram's non-follow log path for one pod (LogHistogramIT ordering). */
  private static String logPath(String ns, String pod, String sinceTime, int tail) {
    return "/api/v1/namespaces/"
        + ns
        + "/pods/"
        + pod
        + "/log?pretty=false&sinceTime="
        + sinceTime
        + "&tailLines="
        + tail
        + "&timestamps=true";
  }

  private void serveLogForTailRange(
      String ns, String pod, String sinceTime, int tailMax, int slack, String body) {
    for (int tail = tailMax - slack; tail <= tailMax; tail++) {
      clusterA.expect().get().withPath(logPath(ns, pod, sinceTime, tail)).andReturn(200, body)
          .always();
    }
  }

  private static String tsLine(String timestamp, String line) {
    return timestamp + " " + line + "\n";
  }

  /** Waits until the caller's own (owner, context) session informer sees the pod. */
  private void awaitPodVisible(String owner, String context, String ns, String name) {
    var session = connections.session(owner, context).orElseThrow();
    await(
        "pod informer on " + owner + "/" + context + " sees " + ns + "/" + name,
        Duration.ofSeconds(10),
        () ->
            session.list(Pod.class).stream()
                .anyMatch(
                    p ->
                        name.equals(p.getMetadata().getName())
                            && ns.equals(p.getMetadata().getNamespace())));
  }

  // ------------------------------------------------------------- ws helpers

  private WsTestClient ws(String subject, Map<String, Object> claims) {
    WsTestClient client = WsTestClient.connect(port, token(subject, claims));
    sockets.add(client);
    return client;
  }

  private static String subscribeLogs(String context, Map<String, Object> params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", "logs");
    node.put("context", context);
    node.put("namespace", "ns");
    node.set("params", MAPPER.valueToTree(params));
    return node.toString();
  }

  private static void assertSubscribed(WsTestClient ws, String description) {
    JsonNode ack = ws.nextFrame(description);
    assertThat(ack.path("type").asString()).as("%s", description).isEqualTo("subscribed");
    assertThat(ack.path("channel").asString()).isEqualTo("logs");
  }

  private static JsonNode assertDenied(WsTestClient ws, String description) {
    JsonNode denial = ws.nextFrame(description);
    assertThat(denial.path("type").asString())
        .as("%s — denial must be an error frame, never subscribed", description)
        .isEqualTo("error");
    return denial;
  }

  // ------------------------------------------------------------- REQ-210.2

  /**
   * Every phase-3 surface requires an authenticated principal under
   * hosted — no anonymous reads, writes, or launches.
   */
  @Test
  void unauthenticated_phase3_requests_are_401() {
    for (String path :
        List.of(
            "/api/clusters/a-ctx/search?q=p",
            "/api/clusters/a-ctx/logs/histogram?target=pods/p1&namespace=ns"
                + "&since=" + SINCE + "&until=" + SINCE.plusSeconds(50) + "&buckets=5",
            "/api/portforwards/saved",
            "/api/portforwards/saved/web")) {
      assertThat(
              restTemplate
                  .exchange(api(path), HttpMethod.GET, null, String.class)
                  .getStatusCode())
          .as("GET %s must require authentication", path)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
    }
    // Mutating verbs with no credentials are denied as 403 (Spring
    // Security's access-denied for unauthenticated writes) rather than the
    // 401 reads get — denied before the controller either way.
    assertThat(
            restTemplate
                .exchange(
                    api("/api/portforwards/saved"),
                    HttpMethod.POST,
                    new HttpEntity<>(configBody("web", "a-ctx")),
                    String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(
            restTemplate
                .exchange(api("/api/portforwards/saved/web"), HttpMethod.DELETE, null, String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(
            restTemplate
                .exchange(
                    api("/api/portforwards/saved/web/launch"), HttpMethod.POST, null, String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
  }

  /**
   * B naming A's context — every phase-3 scoped read family answers the
   * same flat 404 as the phase-1/2 families (invisible == unknown). The
   * pf collection is included: under hosted it is unmapped, and the
   * interceptor still answers 404 first.
   */
  @Test
  void invisible_context_denies_phase3_scoped_reads() {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");

    for (String path :
        List.of(
            "/api/clusters/a-ctx/search?q=p",
            "/api/clusters/a-ctx/logs/histogram?target=pods/p1&namespace=ns"
                + "&since=" + SINCE + "&until=" + SINCE.plusSeconds(50) + "&buckets=5",
            "/api/clusters/a-ctx/portforwards")) {
      assertThat(request(userBHeaders(), HttpMethod.GET, path, null).getStatusCode())
          .as("GET %s must be denied for a caller without the context", path)
          .isEqualTo(HttpStatus.NOT_FOUND);
    }
  }

  /**
   * The context owner reaches every phase-3 read normally: search answers
   * real hits, the histogram buckets a real log read, the saved-config
   * reads answer per-owner state.
   */
  @Test
  void owner_reaches_phase3_reads_on_own_context() {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");

    pod("ns", "p1", Map.of("app", "web"));
    StringBuilder logBody = new StringBuilder();
    for (int i = 0; i < 5; i++) {
      logBody.append(tsLine(SINCE.plusSeconds(5 + 10L * i).toString(), "INFO line " + i));
    }
    serveLogForTailRange("ns", "p1", SINCE.toString(), 100_001, 5, logBody.toString());
    awaitPodVisible(USER_A, "a-ctx", "ns", "p1");

    HttpHeaders a = userAHeaders();

    // Search answers real name hits from the owner's own session.
    ResponseEntity<String> search =
        request(a, HttpMethod.GET, "/api/clusters/a-ctx/search?q=p1", null);
    assertThat(search.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(search.getBody()).contains("p1");

    // The histogram performs the real bounded log read.
    ResponseEntity<String> histogram =
        request(
            a,
            HttpMethod.GET,
            "/api/clusters/a-ctx/logs/histogram?target=pods/p1&namespace=ns&since="
                + SINCE
                + "&until="
                + SINCE.plusSeconds(50)
                + "&buckets=5",
            null);
    assertThat(histogram.getStatusCode())
        .as("histogram on own context (body: %s)", histogram.getBody())
        .isEqualTo(HttpStatus.OK);

    // Saved-config reads answer per-owner app state.
    assertThat(
            request(
                    a,
                    HttpMethod.POST,
                    "/api/portforwards/saved",
                    configBody("web", "a-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(request(a, HttpMethod.GET, "/api/portforwards/saved", null).getBody())
        .contains("web");
    assertThat(request(a, HttpMethod.GET, "/api/portforwards/saved/web", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /**
   * Saved configs are owner-scoped app state: B cannot see, get, delete,
   * or launch A's config — existence is not leaked (the same-name row
   * under B is a separate record).
   */
  @Test
  void saved_configs_are_isolated_per_owner() {
    HttpHeaders a = userAHeaders();
    HttpHeaders b = userBHeaders();

    assertThat(
            request(a, HttpMethod.POST, "/api/portforwards/saved", configBody("web", "a-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    // B's list is empty; A's config name 404s under B on every verb.
    assertThat(request(b, HttpMethod.GET, "/api/portforwards/saved", null).getBody())
        .isEqualTo("[]");
    assertThat(request(b, HttpMethod.GET, "/api/portforwards/saved/web", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(request(b, HttpMethod.DELETE, "/api/portforwards/saved/web", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(
            request(b, HttpMethod.POST, "/api/portforwards/saved/web/launch", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // A still sees the config.
    assertThat(request(a, HttpMethod.GET, "/api/portforwards/saved/web", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /**
   * Launch is unavailable under hosted like every port-forward op —
   * {@code PortForwardService} is {@code @Profile("local")}, so even the
   * owner of a saved config gets the same 404 the cluster-scoped pf
   * routes give, never a 500.
   */
  @Test
  void hosted_launch_is_unavailable() {
    HttpHeaders a = userAHeaders();
    assertThat(
            request(a, HttpMethod.POST, "/api/portforwards/saved", configBody("web", "a-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            request(a, HttpMethod.POST, "/api/portforwards/saved/web/launch", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  // ---- WS fan-in grant legs (identical to exec rules) -----------------------

  /**
   * A workload-source {@code logs} subscribe naming a context outside the
   * caller's visible set is denied at the authorizer before the channel
   * policy runs — identical to the {@code exec} leg in
   * {@code ExecChannelHostedIT}.
   */
  @Test
  void workload_log_subscribe_is_scoped_to_the_calling_principal() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");
    connectAndTrack(userBHeaders(), "ctx");

    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));

    // A's context is invisible to B — the fan-in subscribe is denied.
    wsB.send(subscribeLogs("a-ctx", Map.of("source", "deployments", "name", "web")));
    assertDenied(wsB, "B subscribing workload logs on A's context");

    // B's own open context admits: authorizer passes and the channel
    // policy resolves B's own (owner, context) session — never A's.
    wsB.send(subscribeLogs("ctx", Map.of("source", "deployments", "name", "web")));
    assertSubscribed(wsB, "B subscribing workload logs on own context");
  }

  /**
   * On a protected context the fan-in subscribe carries the exec grant
   * rules verbatim: denied with no {@code params.grant}, denied with a
   * bogus grant, admitted with a live unlock grant issued by {@code POST
   * /api/clusters/{ctx}/unlock}. Pod-source subscriptions stay ungated
   * plain reads on the same connection.
   */
  @Test
  void workload_log_subscribe_grant_legs_are_identical_to_exec() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx", "PROTECTED");

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    Map<String, Object> workload = Map.of("source", "deployments", "name", "web");

    // No grant → denied; the denial names the code and the grant carrier.
    wsA.send(subscribeLogs("a-ctx", workload));
    JsonNode denial = assertDenied(wsA, "workload subscribe without grant on protected ctx");
    assertThat(denial.at("/payload/message").asString())
        .contains("logs denied")
        .contains("locked")
        .contains("params.grant");

    // A bogus grant does not help.
    wsA.send(
        subscribeLogs(
            "a-ctx",
            Map.of("source", "deployments", "name", "web", "grant", "bogus-grant")));
    assertDenied(wsA, "workload subscribe with bogus grant");

    // A live unlock grant admits — same as exec's params.grant.
    String grant = unlock(userAHeaders(), "a-ctx");
    wsA.send(
        subscribeLogs(
            "a-ctx", Map.of("source", "deployments", "name", "web", "grant", grant)));
    assertSubscribed(wsA, "workload subscribe with live grant");

    // Pod-source stays a plain ungated read on the same protected ctx.
    wsA.send(subscribeLogs("a-ctx", Map.of("source", "pods", "name", "p1")));
    assertSubscribed(wsA, "pod-source subscribe on protected ctx");
  }

  /**
   * On a read-only context the fan-in subscribe is denied unconditionally
   * — no grant can unlock read-only — while a pod-source subscribe on the
   * same connection remains a plain read.
   */
  @Test
  void workload_log_subscribe_denied_on_readonly_context() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ro", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ro", "READ_ONLY");

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));

    wsA.send(subscribeLogs("a-ro", Map.of("source", "deployments", "name", "web")));
    JsonNode denial = assertDenied(wsA, "workload subscribe on read-only ctx");
    assertThat(denial.at("/payload/message").asString())
        .contains("logs denied")
        .contains("read_only");

    wsA.send(subscribeLogs("a-ro", Map.of("source", "pods", "name", "p1")));
    assertSubscribed(wsA, "pod-source subscribe on read-only ctx");
  }
}
