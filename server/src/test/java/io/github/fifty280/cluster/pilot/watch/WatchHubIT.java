package io.github.fifty280.cluster.pilot.watch;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpHeaders;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import org.springframework.web.socket.server.HandshakeInterceptor;

/**
 * REQ-003.1/REQ-003.2 — the {@code /ws} endpoint carries typed JSON frames;
 * subscribing to the {@code resources} channel fans out informer deltas as
 * {@code resource-delta} frames (add/update/delete), connection transitions as
 * {@code connection-status} frames, and unsubscribe stops delivery.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class WatchHubIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  /** Records that the handshake-interceptor extension point was consulted. */
  static class RecordingHandshakeInterceptor implements HandshakeInterceptor {
    final List<String> upgrades = new CopyOnWriteArrayList<>();

    @Override
    public boolean beforeHandshake(
        org.springframework.http.server.ServerHttpRequest request,
        org.springframework.http.server.ServerHttpResponse response,
        org.springframework.web.socket.WebSocketHandler wsHandler,
        Map<String, Object> attributes) {
      upgrades.add(request.getURI().getPath());
      return true;
    }

    @Override
    public void afterHandshake(
        org.springframework.http.server.ServerHttpRequest request,
        org.springframework.http.server.ServerHttpResponse response,
        org.springframework.web.socket.WebSocketHandler wsHandler,
        Exception exception) {}
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(new ContextInfo("ctx", cluster.url("/"), true));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return "ctx".equals(contextName)
              ? Optional.of(
                  kubeconfigYaml("ctx", cluster.url("/"))
                      .getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }

    @Bean
    RecordingHandshakeInterceptor recordingHandshakeInterceptor() {
      return new RecordingHandshakeInterceptor();
    }

    /** Denies subscriptions for kind "secrets"; allows everything else. */
    @Bean
    @Primary
    SubscriptionAuthorizer testSubscriptionAuthorizer() {
      return new SubscriptionAuthorizer() {
        @Override
        public boolean authorizeSubscribe(
            WebSocketSession session, WsFrames.Subscription subscription) {
          return !"secrets".equals(subscription.kind());
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired ClusterConnectionManager connections;
  @Autowired InformerDeltaBridge bridge;
  @Autowired RecordingHandshakeInterceptor interceptor;

  private KubernetesClient adminClient;
  private WsTestClient ws;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    ws = WsTestClient.connect(port);
  }

  @AfterEach
  void tearDown() throws IOException {
    if (ws != null) {
      ws.close();
    }
    adminClient.close();
    try {
      connections.disconnect("ctx");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // already disconnected by the test
    }
  }

  private ClusterSession session() {
    return connections.session("ctx").orElseThrow();
  }

  private ConfigMap configMap(String name, String namespace, String value) {
    return new ConfigMapBuilder()
        .withNewMetadata()
        .withName(name)
        .withNamespace(namespace)
        .endMetadata()
        .addToData("k", value)
        .build();
  }

  private void startConfigMapInformer() {
    var informer = session().informer(ConfigMap.class);
    await("configmap informer sync", Duration.ofSeconds(10), informer::hasSynced);
  }

  private void subscribeResources(String context, String namespace, String kind)
      throws IOException {
    ws.send(subscription("subscribe", "resources", context, namespace, kind));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asString()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asString()).isEqualTo("resources");
    assertThat(ack.get("context").asString()).isEqualTo(context);
    assertThat(ack.get("kind").asString()).isEqualTo(kind);
  }

  private static String subscription(
      String type, String channel, String context, String namespace, String kind) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", channel);
    if (context != null) node.put("context", context);
    if (namespace != null) node.put("namespace", namespace);
    if (kind != null) node.put("kind", kind);
    return node.toString();
  }

  // ------------------------------------------------------------------ tests

  @Test
  void subscribe_receives_typed_delta_frame() throws Exception {
    startConfigMapInformer();
    subscribeResources("ctx", null, "configmaps");

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("settings", "team-a", "v1"))
        .create();

    JsonNode frame = ws.nextFrameOfType("resource-delta");
    assertThat(frame.get("channel").asString()).isEqualTo("resources");
    assertThat(frame.get("context").asString()).isEqualTo("ctx");
    assertThat(frame.get("namespace").asString()).isEqualTo("team-a");
    assertThat(frame.get("kind").asString()).isEqualTo("configmaps");

    JsonNode payload = frame.get("payload");
    assertThat(payload.get("action").asString()).isEqualTo("add");
    assertThat(payload.get("name").asString()).isEqualTo("settings");
    assertThat(payload.get("uid").asString()).isNotBlank();
    assertThat(payload.get("resource").get("metadata").get("name").asString())
        .isEqualTo("settings");

    // The injected handshake interceptor extension point was consulted.
    assertThat(interceptor.upgrades).contains("/ws");
  }

  @Test
  void unsubscribe_stops_delivery_and_releases_delta_listener() throws Exception {
    startConfigMapInformer();
    subscribeResources("ctx", null, "configmaps");

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("first", "team-a", "v1"))
        .create();
    ws.nextFrameOfType("resource-delta"); // delivery confirmed

    ws.send(subscription("unsubscribe", "resources", "ctx", null, "configmaps"));
    await("delta listener released", Duration.ofSeconds(5),
        () -> bridge.kindListenerCount() == 0);

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("second", "team-a", "v2"))
        .create();

    assertThat(ws.pollFrame(Duration.ofSeconds(2)))
        .as("no frames after unsubscribe")
        .isNull();
  }

  @Test
  void informer_add_update_delete_map_to_frame_actions_and_delete_carries_identity()
      throws Exception {
    startConfigMapInformer();
    subscribeResources("ctx", null, "configmaps");

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("lifecycle", "team-a", "v1"))
        .create();
    JsonNode added = ws.nextFrameOfType("resource-delta");
    assertThat(added.get("payload").get("action").asString()).isEqualTo("add");
    String uid = added.get("payload").get("uid").asString();

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("lifecycle", "team-a", "v2"))
        .update();
    JsonNode updated = ws.nextFrameOfType("resource-delta");
    assertThat(updated.get("payload").get("action").asString()).isEqualTo("update");

    adminClient.configMaps().inNamespace("team-a").withName("lifecycle").delete();
    JsonNode deleted = ws.nextFrameOfType("resource-delta");
    assertThat(deleted.get("payload").get("action").asString()).isEqualTo("delete");
    // Tombstoning identity: name + uid of the deleted object.
    assertThat(deleted.get("payload").get("name").asString()).isEqualTo("lifecycle");
    assertThat(deleted.get("payload").get("uid").asString()).isEqualTo(uid);
    assertThat(deleted.get("namespace").asString()).isEqualTo("team-a");
    assertThat(deleted.get("kind").asString()).isEqualTo("configmaps");
  }

  @Test
  void subscribe_starts_kind_informer_and_delta_payload_carries_table_row()
      throws Exception {
    // No explicit informer start — the delta bridge resolves the kind through
    // KindRegistry and starts the informer on first subscriber demand.
    subscribeResources("ctx", null, "configmaps");

    adminClient
        .configMaps()
        .inNamespace("team-a")
        .resource(configMap("delta-row", "team-a", "v1"))
        .create();

    JsonNode frame = ws.nextFrameOfType("resource-delta");
    assertThat(frame.get("payload").get("action").asString()).isEqualTo("add");

    // REQ-004.1 seam: the delta carries the same normalized row the REST
    // table returns, so the UI can patch rows in place without kind-specific code.
    JsonNode row = frame.get("payload").get("row");
    assertThat(row).as("delta payload carries the normalized table row").isNotNull();
    assertThat(row.get("context").asString()).isEqualTo("ctx");
    assertThat(row.get("namespace").asString()).isEqualTo("team-a");
    assertThat(row.get("name").asString()).isEqualTo("delta-row");
    assertThat(row.get("uid").asString()).isNotBlank();
    assertThat(row.get("cells").get("kind").get("value").asString()).isEqualTo("ConfigMap");
    assertThat(row.get("cells").get("data").get("value").asLong()).isEqualTo(1);
  }

  @Test
  void connection_status_channel_receives_transition_frames() throws Exception {
    ws.send(subscription("subscribe", "connection-status", null, null, null));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asString()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asString()).isEqualTo("connection-status");

    connections.disconnect("ctx");
    JsonNode frame = ws.nextFrameOfType("connection-status");
    assertThat(frame.get("context").asString()).isEqualTo("ctx");
    assertThat(frame.get("payload").get("status").asString()).isEqualTo("DISCONNECTED");
    assertThat(frame.get("payload").has("occurredAt")).isTrue();

    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    JsonNode reconnected = ws.nextFrameOfType("connection-status");
    assertThat(reconnected.get("payload").get("status").asString()).isEqualTo("CONNECTED");
  }

  @Test
  void invalid_or_denied_subscriptions_get_error_frames() throws Exception {
    // resources channel requires context + kind
    ws.send(subscription("subscribe", "resources", null, null, null));
    JsonNode missing = ws.nextFrame("error frame");
    assertThat(missing.get("type").asString()).isEqualTo("error");

    // unknown channel
    ws.send(subscription("subscribe", "bogus", "ctx", null, "configmaps"));
    assertThat(ws.nextFrame("error frame").get("type").asString()).isEqualTo("error");

    // authorizer denies kind "secrets"
    ws.send(subscription("subscribe", "resources", "ctx", null, "secrets"));
    assertThat(ws.nextFrame("error frame").get("type").asString()).isEqualTo("error");

    // a valid subscription still works after the errors
    ws.send(subscription("subscribe", "connection-status", null, null, null));
    assertThat(ws.nextFrame("subscribed ack").get("type").asString())
        .isEqualTo("subscribed");
  }

  // --------------------------------------------------------------- client

  private static final class WsTestClient {

    private final WebSocketSession session;
    private final BlockingQueue<JsonNode> frames;

    private WsTestClient(WebSocketSession session, BlockingQueue<JsonNode> frames) {
      this.session = session;
      this.frames = frames;
    }

    static WsTestClient connect(int port) {
      try {
        BlockingQueue<JsonNode> frames = new LinkedBlockingQueue<>();
        TextWebSocketHandler handler =
            new TextWebSocketHandler() {
              @Override
              protected void handleTextMessage(WebSocketSession s, TextMessage message)
                  throws IOException {
                frames.add(MAPPER.readTree(message.getPayload()));
              }
            };
        WebSocketSession session =
            new StandardWebSocketClient()
                .execute(
                    handler,
                    new WebSocketHttpHeaders(HttpHeaders.EMPTY),
                    URI.create("ws://127.0.0.1:" + port + "/ws"))
                .get(10, TimeUnit.SECONDS);
        return new WsTestClient(session, frames);
      } catch (Exception e) {
        throw new AssertionError("WS connect failed", e);
      }
    }

    void send(String json) throws IOException {
      session.sendMessage(new TextMessage(json));
    }

    JsonNode pollFrame(Duration timeout) {
      try {
        return frames.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted waiting for frame");
      }
    }

    JsonNode nextFrame(String description) {
      JsonNode frame = pollFrame(Duration.ofSeconds(10));
      if (frame == null) {
        throw new AssertionError("timed out waiting for frame: " + description);
      }
      return frame;
    }

    /** Poll until a frame of the given type arrives (skipping others). */
    JsonNode nextFrameOfType(String type) {
      long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
      while (System.nanoTime() < deadline) {
        JsonNode frame = pollFrame(Duration.ofMillis(200));
        if (frame != null && type.equals(frame.path("type").asString())) {
          return frame;
        }
      }
      throw new AssertionError("timed out waiting for frame of type " + type);
    }

    void close() throws IOException {
      if (session.isOpen()) {
        session.close();
      }
    }
  }
}
