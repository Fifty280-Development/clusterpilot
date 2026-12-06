package io.github.fifty280.cluster.pilot.exec;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.hosted.authz.VisibleContextCache;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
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
 * REQ-107.2 — hosted-mode exec-channel authorization. An {@code exec}
 * subscription naming a context outside the caller's visible set is denied
 * with an {@code error} frame — no new code path: {@code
 * HostedSubscriptionAuthorizer.authorizeSubscribe} already scopes
 * context-naming subscriptions, and this IT proves exec subs inherit it.
 * The authorized leg additionally shows {@link ExecChannelPolicy} resolving
 * the caller's own {@code (owner, context)} session — the subscribe acks
 * only when a live, policy-permitting connection exists for the caller.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class ExecChannelHostedIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;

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
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:exec-channel-hosted-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    clusterA = startMockServer();
  }

  @AfterAll
  static void stopAll() {
    shutdownQuietly(clusterA);
    if (oidc != null) {
      oidc.shutdown();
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
    jdbc.update("DELETE FROM user_kubeconfigs");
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
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/connect"),
            HttpMethod.POST,
            new HttpEntity<>(headers),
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

  // ------------------------------------------------------------- ws helpers

  private WsTestClient ws(String subject, Map<String, Object> claims) {
    WsTestClient client = WsTestClient.connect(port, token(subject, claims));
    sockets.add(client);
    return client;
  }

  private static String subscribeExec(String context) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", "exec");
    node.put("context", context);
    node.put("namespace", "ns");
    node.putObject("params").put("pod", "p1");
    return node.toString();
  }

  // ------------------------------------------------------------ REQ-107.2

  @Test
  void exec_subscribe_on_another_users_context_is_denied() throws Exception {
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "ctx");

    // User B's exec subscribe on A's context: the hosted authorizer scopes
    // it out of B's visible set → denial frame, never a subscribed ack.
    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));
    wsB.send(subscribeExec("ctx"));
    JsonNode denial = wsB.nextFrame("denial frame");
    assertThat(denial.path("type").asString())
        .as("exec subscribe on an invisible context must be denied")
        .isEqualTo("error");

    // The owner can still exec: authorizer admits "ctx" for A, and the exec
    // policy finds A's own live (OPEN) session.
    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    wsA.send(subscribeExec("ctx"));
    JsonNode ack = wsA.nextFrame("subscribed ack");
    assertThat(ack.path("type").asString()).isEqualTo("subscribed");
    assertThat(ack.path("channel").asString()).isEqualTo("exec");
    assertThat(ack.path("context").asString()).isEqualTo("ctx");
  }

  @Test
  void exec_subscribe_without_a_live_connection_is_denied() throws Exception {
    // A owns "ctx" in the vault (visible) but never connected it: the
    // authorizer admits the context, then the exec policy fails closed —
    // no (owner, context) session to run an exec against.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));

    WsTestClient wsA = ws(USER_A, Map.of("groups", List.of("team-x")));
    wsA.send(subscribeExec("ctx"));
    assertThat(wsA.nextFrame("denial frame").path("type").asString())
        .isEqualTo("error");
  }
}
