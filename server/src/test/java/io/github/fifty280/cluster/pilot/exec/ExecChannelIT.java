package io.github.fifty280.cluster.pilot.exec;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.action.ProtectedContextGuard;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.watch.WatchHub;
import io.github.fifty280.cluster.pilot.watch.WsFrames;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import io.github.fifty280.cluster.pilot.watch.SubscriptionAuthorizer;
import org.springframework.web.socket.WebSocketSession;

/**
 * REQ-102.2/REQ-102.3 — the WS {@code exec} channel: a dedicated channel on
 * the {@code SubscriptionLifecycle} seam (the {@code logs} template),
 * carrying base64 byte frames (stdin/stdout/stderr) and resize frames, plus
 * the subscribe-time mutation-policy gate the HTTP interceptor cannot reach.
 *
 * <p>This IT proves the channel contract: subscribe → ack, {@code
 * exec-input}/{@code exec-resize} client messages dispatch to a {@link
 * WatchHub.ClientMessageHandler} bean, lifecycle hooks observe the exec
 * subscription, and policy denials emit {@code error} frames without
 * registering a subscription. The real {@code ExecService} (IMPL-exec-service)
 * is replaced by a benign subclass — it defers all client-message claims to
 * the recording double and returns a silent stub {@link ExecWatch}, so the
 * lifecycle seam still exercises retain/open/close without remote exec
 * traffic or stray notice frames. Producer-side streaming is covered
 * end-to-end by {@code ExecServiceIT}.
 */
@AutoConfigureTestRestTemplate
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "spring.main.allow-bean-definition-overriding=true")
@ActiveProfiles("local")
class ExecChannelIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final List<String> CONTEXTS = List.of("ro", "open", "locked");

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  /**
   * Test double for the {@link WatchHub.ClientMessageHandler} seam IMPL-
   * exec-service will implement with ExecService: claims {@code exec-input}/
   * {@code exec-resize} client messages and records them.
   */
  static class RecordingClientMessageHandler implements WatchHub.ClientMessageHandler {
    final List<WsFrames.ClientMessage> received = new CopyOnWriteArrayList<>();

    @Override
    public boolean handle(WebSocketSession session, WsFrames.ClientMessage message) {
      if (WsFrames.MSG_EXEC_INPUT.equals(message.type())
          || WsFrames.MSG_EXEC_RESIZE.equals(message.type())) {
        // Fail-closed probe: params.boom makes the handler throw so tests can
        // prove a throwing handler denies the message rather than riding.
        if (message.params() != null
            && Boolean.TRUE.equals(message.params().get("boom"))) {
          throw new IllegalStateException("internal handler detail");
        }
        received.add(message);
        return true;
      }
      return false;
    }
  }

  /** Records first/last-subscriber lifecycle events per subscription key. */
  static class RecordingLifecycle implements WatchHub.SubscriptionLifecycle {
    final List<WsFrames.Subscription> firstSubscribers = new CopyOnWriteArrayList<>();
    final List<WsFrames.Subscription> lastUnsubscribers = new CopyOnWriteArrayList<>();

    @Override
    public void onFirstSubscriber(String owner, WsFrames.Subscription subscription) {
      firstSubscribers.add(subscription);
    }

    @Override
    public void onLastUnsubscriber(String owner, WsFrames.Subscription subscription) {
      lastUnsubscribers.add(subscription);
    }
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of(
          "ro", cluster.url("/"),
          "open", cluster.url("/"),
          "locked", cluster.url("/")));
    }

    @Bean
    RecordingClientMessageHandler recordingClientMessageHandler() {
      return new RecordingClientMessageHandler();
    }

    @Bean
    RecordingLifecycle recordingLifecycle() {
      return new RecordingLifecycle();
    }

    /**
     * Fail-closed probe: throws when {@code params.boom} is set — proves a
     * throwing {@link WatchHub.ChannelSubscriptionPolicy} denies the
     * subscribe (error frame, no subscription registered) instead of letting
     * it through.
     */
    @Bean
    WatchHub.ChannelSubscriptionPolicy explodingChannelPolicy() {
      return new WatchHub.ChannelSubscriptionPolicy() {
        @Override
        public Optional<String> denial(String owner, WsFrames.Subscription subscription) {
          if (subscription.params() != null
              && Boolean.TRUE.equals(subscription.params().get("boom"))) {
            throw new IllegalStateException("internal policy detail");
          }
          return Optional.empty();
        }
      };
    }

    /** Registers the recording lifecycle double on the hub (the producer seam). */
    @Bean
    SmartInitializingSingleton registerRecordingLifecycle(
        WatchHub hub, RecordingLifecycle lifecycle) {
      return () -> hub.addSubscriptionLifecycle(lifecycle);
    }

    /**
     * Benign {@link ExecService} replacing the component (same bean name +
     * bean-override enabled): the {@link RecordingClientMessageHandler}
     * double owns {@code exec-input}/{@code exec-resize} here, and the
     * remote open returns a silent stub {@link ExecWatch} — the lifecycle
     * seam still runs retain/open/close, but no remote exec is attempted and
     * no frames are emitted on this channel beyond what tests produce via
     * the hub.
     */
    @Bean
    ExecService execService(
        ClusterConnectionManager connections,
        WatchHub hub,
        SubscriptionAuthorizer authorizer) {
      ExecWatch silent = org.mockito.Mockito.mock(ExecWatch.class);
      // Mockito ≥5.17 default-answers CompletableFuture with
      // completedFuture(null) — a pending future keeps the watch truly silent.
      org.mockito.Mockito.when(silent.exitCode()).thenReturn(new CompletableFuture<>());
      return new ExecService(connections, hub, authorizer) {
        @Override
        public boolean handle(WebSocketSession session, WsFrames.ClientMessage message) {
          return false;
        }

        @Override
        ExecWatch openExec(
            KubernetesClient client,
            String namespace,
            String pod,
            String container,
            String[] command) {
          return silent;
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired TestRestTemplate restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired WatchHub hub;
  @Autowired RecordingClientMessageHandler messageHandler;
  @Autowired RecordingLifecycle lifecycle;

  private WsTestClient ws;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    messageHandler.received.clear();
    lifecycle.firstSubscribers.clear();
    lifecycle.lastUnsubscribers.clear();
    ws = WsTestClient.connect(port);
  }

  @AfterEach
  void tearDown() throws IOException {
    if (ws != null) {
      ws.close();
    }
    // ws.close() returns once the close is sent — the server's reaping of
    // the session's subscriptions (and the producer release they trigger)
    // is async. Wait for it, or the next test's subscribe can land on the
    // dead session's bucket and never start a fresh producer.
    await(
        "exec subscriptions released",
        Duration.ofSeconds(10),
        () -> hub.subscriptionCount() == 0);
    for (String context : CONTEXTS) {
      try {
        connections.disconnect(context);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
  }

  // ------------------------------------------------------------ helpers

  private static String subscribeExec(
      String context, String namespace, String pod, String grant) {
    Map<String, Object> params = new LinkedHashMap<>();
    if (pod != null) {
      params.put("pod", pod);
    }
    if (grant != null) {
      params.put("grant", grant);
    }
    return subscribeExecParams(context, namespace, null, params);
  }

  private static String subscribeExecParams(
      String context, String namespace, String kind, Map<String, ?> params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", "exec");
    if (context != null) {
      node.put("context", context);
    }
    if (namespace != null) {
      node.put("namespace", namespace);
    }
    if (kind != null) {
      node.put("kind", kind);
    }
    node.set("params", MAPPER.valueToTree(params));
    return node.toString();
  }

  private static String execMessage(String type, ObjectNode params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "exec");
    node.put("context", "open");
    node.put("namespace", "ns");
    node.put("kind", "p1"); // the pod the exec targets
    if (params != null) {
      node.set("params", params);
    }
    return node.toString();
  }

  private String unlock(String context) {
    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            "http://127.0.0.1:" + port + "/api/clusters/" + context + "/unlock",
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = (String) response.getBody().get("grant");
    assertThat(grant).isNotBlank();
    return grant;
  }

  // ------------------------------------------------------------- REQ-102.2

  @Test
  void subscribe_ack_and_stdin_dispatch() throws Exception {
    ws.send(subscribeExec("open", "ns", "p1", null));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("exec");
    assertThat(ack.get("context").asText()).isEqualTo("open");
    assertThat(ack.get("namespace").asText()).isEqualTo("ns");
    // The wire contract keeps the pod in params.pod; the registered
    // subscription normalizes it into kind (the field matches() filters on
    // and exec/log frames carry the pod in), which the ack echoes.
    assertThat(ack.get("kind").asText()).isEqualTo("p1");

    // The SubscriptionLifecycle seam observed the normalized exec
    // subscription — producers see the pod in kind, matching the
    // WsFrames.exec frame convention.
    WsFrames.Subscription expected =
        new WsFrames.Subscription(
            "exec", "open", "ns", "p1", Map.of("pod", "p1"));
    assertThat(lifecycle.firstSubscribers).contains(expected);

    // exec-input (base64 stdin) dispatches to a ClientMessageHandler bean.
    ObjectNode input = MAPPER.createObjectNode();
    input.put("data", "aGVsbG8="); // "hello" base64
    ws.send(execMessage("exec-input", input));

    // exec-resize (cols/rows) dispatches the same way.
    ObjectNode resize = MAPPER.createObjectNode();
    resize.put("cols", 120);
    resize.put("rows", 40);
    ws.send(execMessage("exec-resize", resize));

    await(
        "exec-input + exec-resize dispatched",
        Duration.ofSeconds(5),
        () -> messageHandler.received.size() == 2);
    WsFrames.ClientMessage stdinMsg = messageHandler.received.get(0);
    assertThat(stdinMsg.type()).isEqualTo("exec-input");
    assertThat(stdinMsg.channel()).isEqualTo("exec");
    assertThat(stdinMsg.params()).containsEntry("data", "aGVsbG8=");
    WsFrames.ClientMessage resizeMsg = messageHandler.received.get(1);
    assertThat(resizeMsg.type()).isEqualTo("exec-resize");
    assertThat(resizeMsg.params())
        .containsEntry("cols", 120)
        .containsEntry("rows", 40);
  }

  @Test
  void exec_subscribe_validates_required_fields() throws Exception {
    // missing context
    ws.send(subscribeExec(null, "ns", "p1", null));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // missing namespace
    ws.send(subscribeExec("open", null, "p1", null));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // missing params.pod
    ws.send(subscribeExec("open", "ns", null, null));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // a valid subscribe still succeeds after the errors
    ws.send(subscribeExec("open", "ns", "p1", null));
    assertThat(ws.nextFrame("subscribed ack").get("type").asText())
        .isEqualTo("subscribed");
  }

  @Test
  void unknown_client_message_type_still_errors() throws Exception {
    ws.send(execMessage("exec-bogus", null));
    JsonNode frame = ws.nextFrame("error frame");
    assertThat(frame.get("type").asText()).isEqualTo("error");
  }

  @Test
  void exec_frames_route_per_pod_not_per_namespace() throws Exception {
    // REQ-102.1 streams "to the subscriber": one owner holding two exec
    // subscriptions in the same (ctx, ns) must not cross-deliver — a frame
    // produced for pod-b reaches only pod-b's subscriber. kind is
    // normalized to params.pod at subscribe so Subscription.matches
    // filters per-pod (WsFrames.exec carries the pod in kind).
    WsTestClient wsA = WsTestClient.connect(port);
    WsTestClient wsB = WsTestClient.connect(port);
    try {
      wsA.send(subscribeExec("open", "ns", "pod-a", null));
      JsonNode ackA = wsA.nextFrame("pod-a subscribed ack");
      assertThat(ackA.get("type").asText()).isEqualTo("subscribed");
      assertThat(ackA.get("kind").asText()).isEqualTo("pod-a");

      wsB.send(subscribeExec("open", "ns", "pod-b", null));
      JsonNode ackB = wsB.nextFrame("pod-b subscribed ack");
      assertThat(ackB.get("type").asText()).isEqualTo("subscribed");
      assertThat(ackB.get("kind").asText()).isEqualTo("pod-b");

      // The only producer delivery API the seam offers IMPL-exec-service:
      // owner-scoped fan-out of a pod-b stream chunk.
      hub.sendToSubscribers(
          "exec",
          WsFrames.exec("open", "ns", "pod-b", Map.of("stream", "stdout", "data", "aGk=")),
          ConnectionOwnerResolver.LOCAL);

      JsonNode frame = wsB.nextFrameOfType("exec");
      assertThat(frame.get("kind").asText()).isEqualTo("pod-b");
      assertThat(wsA.pollFrame(Duration.ofSeconds(2)))
          .as("pod-b's exec stream must not reach pod-a's subscriber")
          .isNull();
    } finally {
      wsA.close();
      wsB.close();
    }
  }

  @Test
  void exec_subscribe_rejects_kind_disagreeing_with_params_pod() throws Exception {
    // kind is the per-pod routing key, not a free-form filter — a
    // client-supplied kind that disagrees with params.pod is rejected
    // rather than silently overriding the pod the stream targets.
    ws.send(subscribeExecParams("open", "ns", "other-pod", Map.of("pod", "p1")));
    JsonNode denial = ws.nextFrame("error frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(lifecycle.firstSubscribers)
        .noneMatch(s -> "exec".equals(s.channel()));

    // A kind equal to params.pod is accepted unchanged.
    ws.send(subscribeExecParams("open", "ns", "p1", Map.of("pod", "p1")));
    assertThat(ws.nextFrame("subscribed ack").get("type").asText())
        .isEqualTo("subscribed");
  }

  @Test
  void throwing_channel_policy_fails_closed() throws Exception {
    ws.send(subscribeExecParams("open", "ns", null, Map.of("pod", "p1", "boom", true)));
    JsonNode denial = ws.nextFrame("error frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    // Fail closed: a generic denial (no internal exception text) and no
    // subscription registered — the lifecycle seam never observed it.
    assertThat(denial.at("/payload/message").asText())
        .isEqualTo("subscription denied");
    assertThat(lifecycle.firstSubscribers)
        .noneMatch(s -> "exec".equals(s.channel()));
  }

  @Test
  void throwing_client_message_handler_fails_closed() throws Exception {
    ObjectNode boom = MAPPER.createObjectNode();
    boom.put("boom", true);
    ws.send(execMessage("exec-input", boom));
    JsonNode error = ws.nextFrame("error frame");
    assertThat(error.get("type").asText()).isEqualTo("error");
    // The handler's internal exception text must not leak to the client —
    // the hub logs it and emits a static rejection.
    assertThat(error.at("/payload/message").asText())
        .isEqualTo("client message rejected");
    assertThat(messageHandler.received).isEmpty();
  }

  // ------------------------------------------------------------- REQ-102.3

  @Test
  void exec_subscribe_on_readonly_denied() throws Exception {
    ws.send(subscribeExec("ro", "ns", "p1", null));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText()).contains("read-only");

    // No subscription registered — the lifecycle hook never fired for it.
    assertThat(lifecycle.firstSubscribers)
        .noneMatch(s -> "exec".equals(s.channel()) && "ro".equals(s.context()));
  }

  @Test
  void exec_subscribe_on_protected_denied_without_grant_allowed_with() throws Exception {
    // Locked: no grant → denied. The denial names the WS-path grant carrier
    // (params.grant) and the machine-readable code — a WS client cannot send
    // the HTTP X-Unlock-Grant header the HTTP-facing guard message names.
    ws.send(subscribeExec("locked", "ns", "p1", null));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText())
        .contains("locked")
        .contains("params." + ExecChannelPolicy.GRANT_PARAM)
        .doesNotContain(ProtectedContextGuard.GRANT_HEADER);
    assertThat(lifecycle.firstSubscribers)
        .noneMatch(s -> "exec".equals(s.channel()) && "locked".equals(s.context()));

    // A bogus grant does not help.
    ws.send(subscribeExec("locked", "ns", "p1", "bogus-grant"));
    assertThat(ws.nextFrame("denial frame").get("type").asText()).isEqualTo("error");

    // Unlock via the HTTP grant endpoint; the grant travels in params.
    String grant = unlock("locked");
    ws.send(subscribeExec("locked", "ns", "p1", grant));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("exec");
  }

  @Test
  void exec_subscribe_on_unknown_connection_denied() throws Exception {
    ws.send(subscribeExec("ghost", "ns", "p1", null));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
  }

  @Test
  void exec_resubscribe_without_grant_is_regated() throws Exception {
    // Grants are part of the subscription key (params), so a grant-less
    // resubscribe is a fresh policy gate — it cannot ride the granted
    // subscription's registration.
    String grant = unlock("locked");
    ws.send(subscribeExec("locked", "ns", "p1", grant));
    assertThat(ws.nextFrame("subscribed ack").get("type").asText())
        .isEqualTo("subscribed");

    ws.send(subscribeExec("locked", "ns", "p1", null));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(lifecycle.firstSubscribers)
        .noneMatch(
            s ->
                "exec".equals(s.channel())
                    && "locked".equals(s.context())
                    && (s.params() == null || !s.params().containsKey("grant")));
  }
}
