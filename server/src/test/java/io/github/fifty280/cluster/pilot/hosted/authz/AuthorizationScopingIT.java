package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
 * REQ-014.6 / REQ-003.3 — hosted-mode authorization scoping: every API
 * request and WS subscription naming a cluster outside the caller's visible
 * set is denied server-side, and WS frames for a personal cluster reach only
 * their owner while shared-cluster frames reach every permitted user.
 *
 * <p>Also the carried REVIEW-admin-registry-visibility flag (hard gate):
 * connections are keyed by {@code (principal, context)}, so a same-named
 * context belonging to another user can neither be adopted by
 * {@code connect()} nor killed by {@code disconnect()}.
 *
 * <p>Fixture principals (real bearer tokens through the hosted chain):
 * <ul>
 *   <li>{@code admin-1} — {@code roles=[admin]}; registers shared clusters.
 *   <li>{@code user-a} — owns vault context {@code "ctx"} → cluster A.
 *   <li>{@code user-b} — owns vault context {@code "ctx"} → cluster B.
 *       Same context name, different physical clusters: the cross-user
 *       collision case the flag calls out.
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class AuthorizationScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String ADMIN = "admin-1";
  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;
  private static KubernetesMockServer clusterB;
  private static KubernetesMockServer sharedCluster;
  private static KubernetesClient clientA;
  private static KubernetesClient clientB;
  private static KubernetesClient sharedClient;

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
    // Short visible-set TTL so the mid-subscription revocation test observes
    // the bounded staleness cheaply (production default is seconds).
    registry.add("clusterpilot.hosted.authorization-cache-ttl", () -> "500ms");
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:authz-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  /**
   * Direct-mock request timeout. The Fabric8 default (10s) is tight when the
   * whole suite runs in one JVM — a mock queueing behind in-flight watch
   * streams can exceed it transiently. 30s tolerates that without masking a
   * dead server (the request still fails, just later).
   */
  private static final int MOCK_REQUEST_TIMEOUT_MS = 30_000;

  @BeforeAll
  static void startClusters() {
    clusterA = startMockServer();
    clusterB = startMockServer();
    sharedCluster = startMockServer();
    clientA = clusterA.createClient();
    clientB = clusterB.createClient();
    sharedClient = sharedCluster.createClient();
    for (KubernetesClient client : List.of(clientA, clientB, sharedClient)) {
      client.getConfiguration().setRequestTimeout(MOCK_REQUEST_TIMEOUT_MS);
    }
  }

  @AfterAll
  static void stopAll() {
    // Per-resource teardown: a mock wedged mid-run must not mask the rest of
    // the cleanup (a failing shutdown used to surface as the class's sole
    // ERROR, hiding the real earlier failure).
    for (KubernetesClient client : List.of(clientA, clientB, sharedClient)) {
      try {
        client.close();
      } catch (RuntimeException ignored) {
      }
    }
    for (KubernetesMockServer cluster : List.of(clusterA, clusterB, sharedCluster)) {
      try {
        shutdownQuietly(cluster);
      } catch (RuntimeException ignored) {
      }
    }
    if (oidc != null) {
      try {
        oidc.shutdown();
      } catch (RuntimeException ignored) {
      }
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;

  /** (headers, context) pairs to disconnect after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();
  private final List<WsTestClient> sockets = new ArrayList<>();

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM admin_cluster_subjects");
    jdbc.update("DELETE FROM admin_cluster_groups");
    jdbc.update("DELETE FROM admin_clusters");
    jdbc.update("DELETE FROM user_kubeconfigs");
    // The JDBC wipe bypasses the API write edges — drop cached visible sets
    // so no test inherits another's entries.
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

  private static HttpHeaders adminHeaders() {
    return bearer(ADMIN, Map.of("roles", List.of("admin")));
  }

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
    body.add("file", resource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)));
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
  }

  private long adminCreate(
      HttpHeaders headers, String name, String kubeconfigYaml, String subjects, String groups) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)));
    body.add("allowedSubjects", subjects);
    body.add("allowedGroups", groups);
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/admin/clusters"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    try {
      return MAPPER.readTree(response.getBody()).get("id").asLong();
    } catch (Exception e) {
      throw new AssertionError("admin create response carried no id", e);
    }
  }

  /** Replaces the cluster's access policy — {@code subjects} replaces allowedSubjects entirely. */
  private void adminUpdatePolicy(HttpHeaders headers, long id, String subjects) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("allowedSubjects", subjects);
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/admin/clusters/" + id),
            HttpMethod.PUT,
            new HttpEntity<>(body, multipart),
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  private ResponseEntity<String> contexts(HttpHeaders headers) {
    return restTemplate.exchange(
        api("/api/contexts"), HttpMethod.GET, new HttpEntity<>(headers), String.class);
  }

  private ResponseEntity<String> connect(HttpHeaders headers, String context) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/connect"),
        HttpMethod.POST,
        new HttpEntity<>(headers),
        String.class);
  }

  /**
   * Connects with a bounded 5xx retry. The app's connect does a synchronous
   * upstream probe with a ~2s deadline — a mock momentarily queued behind
   * watch streams returns 502 transiently, so a single attempt flakes under
   * load. A dead mock still fails, after ~60s of retries.
   */
  private void connectAndTrack(HttpHeaders headers, String context) {
    ResponseEntity<String> response = connect(headers, context);
    long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
    while (response.getStatusCode().is5xxServerError()
        && System.nanoTime() < deadline) {
      try {
        Thread.sleep(250);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      response = connect(headers, context);
    }
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(() -> disconnect(headers, context));
  }

  private ResponseEntity<String> disconnect(HttpHeaders headers, String context) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/disconnect"),
        HttpMethod.POST,
        new HttpEntity<>(headers),
        String.class);
  }

  private ResponseEntity<String> table(HttpHeaders headers, String context, String kind) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/kinds/" + kind + "/table"),
        HttpMethod.GET,
        new HttpEntity<>(headers),
        String.class);
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static Set<String> contextNames(ResponseEntity<String> response) throws Exception {
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    Set<String> names = new LinkedHashSet<>();
    for (JsonNode node : MAPPER.readTree(response.getBody())) {
      names.add(node.get("name").asString());
    }
    return names;
  }

  private static Set<String> rowNames(ResponseEntity<String> tableResponse) throws Exception {
    assertThat(tableResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
    Set<String> names = new LinkedHashSet<>();
    for (JsonNode row : MAPPER.readTree(tableResponse.getBody()).get("rows")) {
      names.add(row.get("name").asString());
    }
    return names;
  }

  // ------------------------------------------------------------- ws helpers

  private WsTestClient ws(String subject, Map<String, Object> claims) {
    WsTestClient client = WsTestClient.connect(port, token(subject, claims));
    sockets.add(client);
    return client;
  }

  private static String subscribe(String channel, String context, String kind) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", channel);
    if (context != null) {
      node.put("context", context);
    }
    if (kind != null) {
      node.put("kind", kind);
    }
    return node.toString();
  }

  /** Next {@code resource-delta} frame carrying {@code name} in its payload. */
  private static JsonNode nextDeltaNamed(WsTestClient client, String name) {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = client.pollFrame(Duration.ofMillis(250));
      if (frame != null
          && "resource-delta".equals(frame.path("type").asString())
          && name.equals(frame.path("payload").path("name").asString())) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for resource-delta named " + name);
  }

  /** Asserts no {@code resource-delta} frame naming any of {@code names} arrives in the window. */
  private static void assertNoDeltaWithin(WsTestClient client, Duration window, String... names) {
    long deadline = System.nanoTime() + window.toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = client.pollFrame(Duration.ofMillis(100));
      if (frame != null && "resource-delta".equals(frame.path("type").asString())) {
        String name = frame.path("payload").path("name").asString();
        for (String denied : names) {
          assertThat(name)
              .as("client must not receive a delta for %s", denied)
              .isNotEqualTo(denied);
        }
      }
    }
  }

  private static void configMap(KubernetesClient client, String namespace, String name) {
    client
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .addToData("k", "v")
                .build())
        .create();
  }

  // ------------------------------------------------------------ REQ-014.6

  @Test
  void api_requests_naming_invisible_clusters_are_denied() throws Exception {
    // A shared cluster only user-b may see; B connects it so a live session
    // exists — the leak the carried flag calls out is exactly this shape.
    adminCreate(
        adminHeaders(), "b-only", kubeconfigYaml("b-only-ctx", sharedCluster.url("/")), "user-b", "");
    connectAndTrack(userBHeaders(), "b-only-ctx");

    // A does not see the context at all…
    assertThat(contextNames(contexts(userAHeaders()))).doesNotContain("b-only-ctx");

    // …and must not reach B's live session through any cluster-scoped route.
    assertThat(table(userAHeaders(), "b-only-ctx", "configmaps").getStatusCode())
        .as("read on an invisible context must be denied even while B's session is live")
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(connect(userAHeaders(), "b-only-ctx").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(disconnect(userAHeaders(), "b-only-ctx").getStatusCode())
        .as("A must not be able to kill B's session")
        .isEqualTo(HttpStatus.NOT_FOUND);

    // B's own access is unaffected.
    assertThat(table(userBHeaders(), "b-only-ctx", "configmaps").getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  @Test
  void same_named_contexts_are_isolated_per_owner() throws Exception {
    // Both users name their personal context "ctx" but point it at different
    // clusters — the cross-principal collision the carried flag describes.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    configMap(clientA, "iso-a", "iso-cm-a");
    configMap(clientB, "iso-b", "iso-cm-b");

    // B connects first: under the global-context-keyed map this is the
    // session A's connect() would silently adopt.
    connectAndTrack(userBHeaders(), "ctx");
    connectAndTrack(userAHeaders(), "ctx");

    // Each user's table must come from their OWN cluster.
    assertThat(rowNames(table(userAHeaders(), "ctx", "configmaps")))
        .as("A's session must serve cluster A, not the adopted B session")
        .contains("iso-cm-a")
        .doesNotContain("iso-cm-b");
    assertThat(rowNames(table(userBHeaders(), "ctx", "configmaps")))
        .contains("iso-cm-b")
        .doesNotContain("iso-cm-a");
  }

  @Test
  void disconnect_is_scoped_to_the_calling_owner() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    connectAndTrack(userAHeaders(), "ctx");
    connectAndTrack(userBHeaders(), "ctx");

    assertThat(disconnect(userAHeaders(), "ctx").getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);

    assertThat(table(userBHeaders(), "ctx", "configmaps").getStatusCode())
        .as("A disconnecting its own ctx must not kill B's same-named session")
        .isEqualTo(HttpStatus.OK);
    assertThat(table(userAHeaders(), "ctx", "configmaps").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void ws_subscription_to_invisible_context_is_denied() throws Exception {
    adminCreate(
        adminHeaders(), "b-only", kubeconfigYaml("b-only-ctx", sharedCluster.url("/")), "user-b", "");
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "ctx");

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));

    wsA.send(subscribe("resources", "b-only-ctx", "configmaps"));
    assertThat(wsA.nextFrame("error frame").path("type").asString())
        .as("subscription naming an invisible context must be denied")
        .isEqualTo("error");

    wsA.send(subscribe("resources", "ctx", "configmaps"));
    assertThat(wsA.nextFrame("subscribed ack").path("type").asString())
        .isEqualTo("subscribed");
  }

  // ------------------------------------------------------------ REQ-003.3

  @Test
  void ws_personal_cluster_frames_reach_only_their_owner() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    configMap(clientA, "wsc-a", "wsc-cm-a");
    configMap(clientB, "wsc-b", "wsc-cm-b");
    connectAndTrack(userAHeaders(), "ctx");
    connectAndTrack(userBHeaders(), "ctx");

    // Identical subscription keys on two different principals — each must be
    // fed by its own owner's session.
    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));
    wsA.send(subscribe("resources", "ctx", "configmaps"));
    wsB.send(subscribe("resources", "ctx", "configmaps"));
    assertThat(wsA.nextFrame("A subscribed").path("type").asString()).isEqualTo("subscribed");
    assertThat(wsB.nextFrame("B subscribed").path("type").asString()).isEqualTo("subscribed");

    // Initial-list adds prove which cluster each user's deltas come from.
    nextDeltaNamed(wsA, "wsc-cm-a");
    nextDeltaNamed(wsB, "wsc-cm-b");

    configMap(clientB, "wsc-b", "wsc-late-b");
    nextDeltaNamed(wsB, "wsc-late-b");

    assertNoDeltaWithin(wsA, Duration.ofSeconds(2), "wsc-cm-b", "wsc-late-b");
  }

  @Test
  void shared_cluster_frames_reach_both_permitted_users() throws Exception {
    adminCreate(
        adminHeaders(),
        "shared",
        kubeconfigYaml("shared-ctx", sharedCluster.url("/")),
        "user-a,user-b",
        "");
    configMap(sharedClient, "shared-ns", "shared-cm");
    connectAndTrack(userAHeaders(), "shared-ctx");
    connectAndTrack(userBHeaders(), "shared-ctx");

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));
    wsA.send(subscribe("resources", "shared-ctx", "configmaps"));
    wsB.send(subscribe("resources", "shared-ctx", "configmaps"));
    assertThat(wsA.nextFrame("A subscribed").path("type").asString()).isEqualTo("subscribed");
    assertThat(wsB.nextFrame("B subscribed").path("type").asString()).isEqualTo("subscribed");

    nextDeltaNamed(wsA, "shared-cm");
    nextDeltaNamed(wsB, "shared-cm");
  }

  @Test
  void connection_status_frames_are_owner_scoped() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));
    wsA.send(subscribe("connection-status", null, null));
    wsB.send(subscribe("connection-status", null, null));
    assertThat(wsA.nextFrame("A subscribed").path("type").asString()).isEqualTo("subscribed");
    assertThat(wsB.nextFrame("B subscribed").path("type").asString()).isEqualTo("subscribed");

    connectAndTrack(userAHeaders(), "ctx");

    JsonNode frame = wsA.nextFrameOfType("connection-status");
    assertThat(frame.path("context").asString()).isEqualTo("ctx");
    assertThat(frame.path("payload").path("status").asString()).isEqualTo("CONNECTED");

    assertThat(wsB.pollFrame(Duration.ofSeconds(2)))
        .as("B must not observe A's personal connection lifecycle")
        .isNull();
  }

  @Test
  void ws_delivery_stops_when_visibility_is_revoked_mid_subscription() throws Exception {
    // A subscribes to a shared cluster it may see, receives deltas…
    long clusterId =
        adminCreate(
            adminHeaders(), "rev", kubeconfigYaml("rev-ctx", sharedCluster.url("/")), "user-a", "");
    connectAndTrack(userAHeaders(), "rev-ctx");

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    wsA.send(subscribe("resources", "rev-ctx", "configmaps"));
    assertThat(wsA.nextFrame("A subscribed").path("type").asString()).isEqualTo("subscribed");

    configMap(sharedClient, "rev-ns", "rev-cm-1");
    nextDeltaNamed(wsA, "rev-cm-1");

    // …then the admin narrows the access policy so nobody is permitted.
    adminUpdatePolicy(adminHeaders(), clusterId, "");

    // The visible-set cache bounds staleness to its TTL (500ms in this IT).
    // Sleep well past it so the next delivery check re-resolves the revoked
    // set before the new delta is produced.
    Thread.sleep(1500);
    assertThat(table(userAHeaders(), "rev-ctx", "configmaps").getStatusCode())
        .as("HTTP scoping shares the cache — post-TTL the revoked context must 404")
        .isEqualTo(HttpStatus.NOT_FOUND);

    configMap(sharedClient, "rev-ns", "rev-cm-2");
    assertNoDeltaWithin(wsA, Duration.ofSeconds(3), "rev-cm-2");

    // And a fresh subscribe naming the revoked context is denied outright.
    wsA.send(subscribe("resources", "rev-ctx", "secrets"));
    assertThat(wsA.nextFrameOfType("error").path("type").asString())
        .as("re-subscribing to a revoked context must be denied live, not ride the cache")
        .isEqualTo("error");
  }
}
