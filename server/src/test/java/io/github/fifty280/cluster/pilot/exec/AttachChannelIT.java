package io.github.fifty280.cluster.pilot.exec;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.action.ProtectedContextGuard;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.watch.SubscriptionAuthorizer;
import io.github.fifty280.cluster.pilot.watch.WatchHub;
import io.github.fifty280.cluster.pilot.watch.WsFrames;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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

/**
 * REQ-903.1 — the WS {@code attach} channel: a {@code subscribe} opens one
 * {@code pods/attach} per {@code (owner, subscription)} (the {@link
 * ExecService} template — the same {@code SubscriptionLifecycle},
 * {@code ClientMessageHandler} and {@code ChannelSubscriptionPolicy}
 * seams), streams the container's existing stdout/stderr as base64 frames,
 * and forwards {@code attach-input} bytes to the attached process's stdin.
 * Policy parity with exec: read-only and locked-protected connections are
 * denied at subscribe, the latter gated on a live unlock grant.
 *
 * <p>The remote attach open is stubbed through the {@code openAttach} seam
 * (same approach as {@code ExecServiceIT}) — the test {@link AttachChannel}
 * bean replaces the component and returns {@code ExecServiceIT.StubExecWatch}
 * doubles, so no real {@code pods/attach} upgrade reaches the mock API
 * server.
 */
@AutoConfigureTestRestTemplate
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "spring.main.allow-bean-definition-overriding=true")
@ActiveProfiles("local")
class AttachChannelIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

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

  /** A recorded {@code openAttach} call plus the stub watch it returned. */
  record AttachOpen(String namespace, String pod, String container, ExecServiceIT.StubExecWatch watch) {}

  /** Records every {@code openAttach} call and hands out stub watches. */
  static final class AttachStubControl {
    final List<AttachOpen> opens = new CopyOnWriteArrayList<>();

    ExecWatch open(String namespace, String pod, String container) {
      ExecServiceIT.StubExecWatch watch = new ExecServiceIT.StubExecWatch(true);
      opens.add(new AttachOpen(namespace, pod, container, watch));
      return watch;
    }

    void reset() {
      opens.clear();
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
    AttachStubControl attachStubControl() {
      return new AttachStubControl();
    }

    /**
     * Replaces the component-scanned {@link AttachChannel} (same bean name +
     * bean-override enabled) with a subclass interposing stub {@link
     * ExecWatch}es through the {@code openAttach} seam — the lifecycle,
     * streaming and stdin paths all run for real.
     */
    @Bean
    AttachChannel attachChannel(
        ClusterConnectionManager connections,
        WatchHub hub,
        SubscriptionAuthorizer authorizer,
        AttachStubControl control) {
      return new AttachChannel(connections, hub, authorizer) {
        @Override
        ExecWatch openAttach(
            KubernetesClient client, String namespace, String pod, String container) {
          return control.open(namespace, pod, container);
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired TestRestTemplate restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired WatchHub hub;
  @Autowired AttachChannel attachChannel;
  @Autowired AttachStubControl control;

  private WsTestClient ws;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    control.reset();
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
    await("attach sessions released", TIMEOUT, () -> attachChannel.sessionCount() == 0);
    for (String context : CONTEXTS) {
      try {
        connections.disconnect(context);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
  }

  // ---------------------------------------------------------------- helpers

  private static String attachSubscribe(
      String type, String context, String namespace, String pod,
      String container, String grant) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "attach");
    if (context != null) {
      node.put("context", context);
    }
    if (namespace != null) {
      node.put("namespace", namespace);
    }
    ObjectNode params = node.putObject("params");
    if (pod != null) {
      params.put("pod", pod);
    }
    if (container != null) {
      params.put("container", container);
    }
    if (grant != null) {
      params.put("grant", grant);
    }
    return node.toString();
  }

  private static String attachSubscribe(String context, String namespace, String pod) {
    return attachSubscribe("subscribe", context, namespace, pod, null, null);
  }

  private static String attachInput(String context, String ns, String pod, String base64Data) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "attach-input");
    node.put("channel", "attach");
    node.put("context", context);
    node.put("namespace", ns);
    node.put("kind", pod);
    node.putObject("params").put("data", base64Data);
    return node.toString();
  }

  private String subscribe(String pod) throws IOException {
    return subscribe("open", pod);
  }

  private String subscribe(String context, String pod) throws IOException {
    ws.send(attachSubscribe(context, "ns", pod));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("attach");
    return ack.get("kind").asText();
  }

  private AttachOpen awaitOpen(int index) {
    await("attach opened", TIMEOUT, () -> control.opens.size() > index);
    return control.opens.get(index);
  }

  /** Next {@code attach} frame carrying a byte payload (notices skipped). */
  private JsonNode nextAttachData() {
    long deadline = System.nanoTime() + timeout(TIMEOUT).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.pollFrame(Duration.ofMillis(200));
      if (frame != null
          && "attach".equals(frame.path("type").asText())
          && frame.path("payload").hasNonNull("data")) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for an attach data frame");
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

  private static String b64(String text) {
    return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
  }

  private static String decode(JsonNode data) {
    return new String(Base64.getDecoder().decode(data.asText()), StandardCharsets.UTF_8);
  }

  // ------------------------------------------------------------------ tests

  @Test
  void subscribe_streams_stdout_and_unsubscribe_kills() throws Exception {
    assertThat(subscribe("p1")).isEqualTo("p1");

    AttachOpen open = awaitOpen(0);
    assertThat(open.namespace()).isEqualTo("ns");
    assertThat(open.pod()).isEqualTo("p1");
    assertThat(open.container()).isNull(); // subscription named no container
    await("attach counted as open", TIMEOUT, () -> attachChannel.openAttachCount() == 1);

    // Remote stdout → a base64 stdout attach frame routed to this pod's
    // subscriber — the same frame shape as exec on its own channel.
    open.watch().emitStdout("attached output");
    JsonNode frame = nextAttachData();
    assertThat(frame.get("type").asText()).isEqualTo("attach");
    assertThat(frame.get("channel").asText()).isEqualTo("attach");
    assertThat(frame.get("context").asText()).isEqualTo("open");
    assertThat(frame.get("namespace").asText()).isEqualTo("ns");
    assertThat(frame.get("kind").asText()).isEqualTo("p1");
    JsonNode payload = frame.get("payload");
    assertThat(payload.get("stream").asText()).isEqualTo("stdout");
    assertThat(decode(payload.get("data"))).isEqualTo("attached output");

    // The last unsubscribe kills the attach.
    ws.send(attachSubscribe("unsubscribe", "open", "ns", "p1", null, null));
    await("attach watch closed", TIMEOUT, () -> open.watch().closed.get());
    await("session released", TIMEOUT, () -> attachChannel.sessionCount() == 0);
    await("no live attaches", TIMEOUT, () -> attachChannel.openAttachCount() == 0);
  }

  @Test
  void attach_input_writes_stdin() throws Exception {
    subscribe("p1");
    AttachOpen open = awaitOpen(0);

    ws.send(attachInput("open", "ns", "p1", b64("input-bytes")));

    await("stdin written", TIMEOUT,
        () -> "input-bytes".equals(open.watch().stdin.toString()));
  }

  @Test
  void attach_input_for_an_unsubscribed_pod_does_not_reach_the_attach() throws Exception {
    subscribe("p1");
    AttachOpen open = awaitOpen(0);

    // Session holds an attach subscription for p1 only — stdin naming
    // another pod must not be delivered anywhere (self-validation).
    ws.send(attachInput("open", "ns", "p2", b64("BAD")));
    ws.send(attachInput("open", "ns", "p1", b64("OK")));

    await("only the subscribed pod's input arrived", TIMEOUT,
        () -> "OK".equals(open.watch().stdin.toString()));
  }

  @Test
  void attach_subscribe_validates_required_fields() throws Exception {
    // missing context
    ws.send(attachSubscribe(null, "ns", "p1"));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // missing namespace
    ws.send(attachSubscribe("open", null, "p1"));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // missing params.pod
    ws.send(attachSubscribe("open", "ns", null));
    assertThat(ws.nextFrame("error frame").get("type").asText()).isEqualTo("error");

    // a valid subscribe still succeeds after the errors
    assertThat(subscribe("p1")).isEqualTo("p1");
  }

  @Test
  void attach_frames_route_per_pod_not_per_namespace() throws Exception {
    WsTestClient wsA = WsTestClient.connect(port);
    WsTestClient wsB = WsTestClient.connect(port);
    try {
      wsA.send(attachSubscribe("open", "ns", "pod-a"));
      assertThat(wsA.nextFrame("pod-a subscribed ack").get("kind").asText())
          .isEqualTo("pod-a");
      wsB.send(attachSubscribe("open", "ns", "pod-b"));
      assertThat(wsB.nextFrame("pod-b subscribed ack").get("kind").asText())
          .isEqualTo("pod-b");

      hub.sendToSubscribers(
          "attach",
          WsFrames.attach("open", "ns", "pod-b", Map.of("stream", "stdout", "data", "aGk=")),
          ConnectionOwnerResolver.LOCAL);

      JsonNode frame = wsB.nextFrameOfType("attach");
      assertThat(frame.get("kind").asText()).isEqualTo("pod-b");
      assertThat(wsA.pollFrame(Duration.ofSeconds(2)))
          .as("pod-b's attach stream must not reach pod-a's subscriber")
          .isNull();
    } finally {
      wsA.close();
      wsB.close();
    }
  }

  // ------------------------------------------------------------- policy gates

  @Test
  void attach_subscribe_on_readonly_denied() throws Exception {
    ws.send(attachSubscribe("ro", "ns", "p1"));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText()).contains("read-only");
    assertThat(control.opens).isEmpty();
  }

  @Test
  void attach_subscribe_on_protected_denied_without_grant_allowed_with() throws Exception {
    // Locked: no grant → denied; the denial names the WS-path grant carrier
    // (params.grant), not the HTTP header a WS client cannot send.
    ws.send(attachSubscribe("locked", "ns", "p1"));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText())
        .contains("locked")
        .contains("params." + AttachChannelPolicy.GRANT_PARAM)
        .doesNotContain(ProtectedContextGuard.GRANT_HEADER);

    // A bogus grant does not help.
    ws.send(attachSubscribe("subscribe", "locked", "ns", "p1", null, "bogus-grant"));
    assertThat(ws.nextFrame("denial frame").get("type").asText()).isEqualTo("error");

    // A live unlock grant opens the channel.
    String grant = unlock("locked");
    ws.send(attachSubscribe("subscribe", "locked", "ns", "p1", null, grant));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("attach");
  }

  @Test
  void attach_subscribe_on_unknown_connection_denied() throws Exception {
    ws.send(attachSubscribe("ghost", "ns", "p1"));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(control.opens).isEmpty();
  }

  @Test
  void socket_close_cleans_up_the_attach() throws Exception {
    subscribe("p1");
    AttachOpen open = awaitOpen(0);

    ws.close();

    await("attach watch closed on socket close", TIMEOUT, () -> open.watch().closed.get());
    await("session released", TIMEOUT, () -> attachChannel.sessionCount() == 0);
    await("no live attaches", TIMEOUT, () -> attachChannel.openAttachCount() == 0);
  }
}
