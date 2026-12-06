package io.github.fifty280.cluster.pilot.log;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.log.LogServiceIT.TestBeans;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-009.1–.3 — the {@code logs} WS channel: a log subscription resolves a
 * pod or workload controller to its ready pods, streams each pod's log with
 * per-pod attribution, applies level/regex/time filters before delivery,
 * bounds the historical tail via {@code tailLines}, and tears the upstream
 * streams down on unsubscribe or pod-stream end.
 *
 * <p>The mock API server runs the mixed dispatcher: explicit {@code /log}
 * expectations serve deterministic line bodies while CRUD handles pod and
 * workload fixtures.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(TestBeans.class)
class LogServiceIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    Map<io.fabric8.mockwebserver.ServerRequest, java.util.Queue<io.fabric8.mockwebserver.ServerResponse>>
        responses = new LinkedHashMap<>();
    cluster =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            responses,
            new KubernetesMixedDispatcher(responses),
            false);
    cluster.init();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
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
                  kubeconfigYaml("ctx", cluster.url("/")).getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired ClusterConnectionManager connections;
  @Autowired LogService logService;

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
    // ws.close() returns once the close is sent — the server's reaping of
    // the session's subscriptions (and the producer release they trigger)
    // is async. Wait for it, or the next test's subscribe can land on the
    // dead session's bucket and never start a fresh producer.
    await(
        "log sessions released",
        Duration.ofSeconds(10),
        () -> logService.subscriptionCount() == 0);
    adminClient.close();
    try {
      connections.disconnect("ctx");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // already disconnected by the test
    }
  }

  // ---------------------------------------------------------------- fixtures

  private static Pod pod(String ns, String name, Map<String, String> labels, boolean ready) {
    var builder =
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
            .endSpec();
    var pod = builder.build();
    var status = new io.fabric8.kubernetes.api.model.PodStatus();
    if (ready) {
      var condition = new io.fabric8.kubernetes.api.model.PodCondition();
      condition.setType("Ready");
      condition.setStatus("True");
      status.setConditions(List.of(condition));
    }
    pod.setStatus(status);
    return pod;
  }

  private void createPod(String ns, String name, Map<String, String> labels, boolean ready) {
    adminClient.pods().inNamespace(ns).resource(pod(ns, name, labels, ready)).create();
  }

  private void createDeployment(String ns, String name, Map<String, String> selector) {
    adminClient
        .apps()
        .deployments()
        .inNamespace(ns)
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .endMetadata()
                .withNewSpec()
                .withNewSelector()
                .withMatchLabels(selector)
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .withLabels(selector)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .build())
        .create();
  }

  /**
   * The exact path the client emits for a follow+tail+timestamps log request
   * (verified against fabric8's PodOperationContext#getLogParameters ordering:
   * pretty, container, tailLines, timestamps, then &follow=true from watchLog).
   */
  private static String logPath(String ns, String pod, int tail) {
    return "/api/v1/namespaces/"
        + ns
        + "/pods/"
        + pod
        + "/log?pretty=false&tailLines="
        + tail
        + "&timestamps=true&follow=true";
  }

  private void serveLog(String ns, String pod, String body) {
    cluster
        .expect()
        .get()
        .withPath(logPath(ns, pod, 100))
        .andReturn(200, body)
        .always();
  }

  private static String tsLine(String timestamp, String line) {
    return timestamp + " " + line + "\n";
  }

  // ---------------------------------------------------------------- helpers

  private static String subscription(String type, Map<String, Object> params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "logs");
    node.put("context", "ctx");
    if (params != null) {
      node.set("params", MAPPER.valueToTree(params));
    }
    return node.toString();
  }

  private static String subscription(String type, String namespace, Map<String, Object> params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "logs");
    node.put("context", "ctx");
    if (namespace != null) {
      node.put("namespace", namespace);
    }
    if (params != null) {
      node.set("params", MAPPER.valueToTree(params));
    }
    return node.toString();
  }

  private void subscribe(String namespace, Map<String, Object> params) throws IOException {
    ws.send(subscription("subscribe", namespace, params));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asString()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asString()).isEqualTo("logs");
  }

  /** Next {@code log} frame carrying a real line (notices are skipped). */
  private JsonNode nextLine() {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.nextFrameOfType("log");
      JsonNode payload = frame.get("payload");
      if (payload != null && !payload.hasNonNull("notice")) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for a log line frame");
  }

  /** Next {@code log} frame carrying a notice (line frames are skipped). */
  private JsonNode nextNotice() {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.nextFrameOfType("log");
      JsonNode payload = frame.get("payload");
      if (payload != null && payload.hasNonNull("notice")) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for a log notice frame");
  }

  /** All log-line payloads received within a bounded drain window. */
  private List<JsonNode> drainLines(Duration window) {
    List<JsonNode> lines = new ArrayList<>();
    long deadline = System.nanoTime() + window.toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.pollFrame(Duration.ofMillis(150));
      if (frame == null) {
        continue;
      }
      JsonNode payload = frame.get("payload");
      if ("log".equals(frame.path("type").asString())
          && payload != null
          && !payload.hasNonNull("notice")) {
        lines.add(payload);
      }
    }
    return lines;
  }

  // ------------------------------------------------------------------ tests

  @Test
  void deployment_resolves_all_ready_pods_with_source_attribution() throws Exception {
    String ns = "logs-dep";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    createPod(ns, "web-1", selector, true);
    createPod(ns, "web-2", selector, true);
    createPod(ns, "web-down", selector, false); // not Ready — must not stream
    createPod(ns, "unrelated", Map.of("app", "other"), true);

    serveLog(ns, "web-0", tsLine("2026-11-13T10:00:00Z", "INFO web-0 first"));
    serveLog(ns, "web-1", tsLine("2026-11-13T10:00:00Z", "INFO web-1 first"));
    serveLog(ns, "web-2", tsLine("2026-11-13T10:00:00Z", "INFO web-2 first"));
    serveLog(ns, "web-down", tsLine("2026-11-13T10:00:00Z", "INFO must never arrive"));
    serveLog(ns, "unrelated", tsLine("2026-11-13T10:00:00Z", "INFO must never arrive"));

    // Snapshot before subscribing: the LogService bean is shared across
    // tests in this context, so the cumulative counter is not per-test.
    long alreadyOpened = logService.streamsOpenedTotal();
    subscribe(ns, Map.of("source", "deployments", "name", "web"));

    List<JsonNode> lines = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      lines.add(nextLine().get("payload"));
    }
    assertThat(lines.stream().map(p -> p.get("pod").asString()))
        .containsExactlyInAnyOrder("web-0", "web-1", "web-2");
    // Per-pod attribution: the frame's kind slot names the emitting pod and
    // the payload repeats it alongside its container.
    for (JsonNode ignored : lines) {
      assertThat(ignored.get("pod").asString()).startsWith("web-");
      assertThat(ignored.get("container").asString()).isEqualTo("app");
    }

    // Non-ready / unselected pods never open a stream — assert at service
    // level. The cumulative counter is the right probe: mock /log bodies
    // EOF fast, so the openStreamCount gauge may already be back at zero.
    assertThat(drainLines(Duration.ofSeconds(1)))
        .as("no lines from unready/unselected pods")
        .noneMatch(p -> "web-down".equals(p.get("pod").asString()))
        .noneMatch(p -> "unrelated".equals(p.get("pod").asString()));
    assertThat(logService.streamsOpenedTotal() - alreadyOpened)
        .as("exactly the three ready, selected pods opened streams")
        .isEqualTo(3);
  }

  @Test
  void level_filter_delivers_only_matching_severities() throws Exception {
    String ns = "logs-level";
    createPod(ns, "p", Map.of(), true);
    serveLog(
        ns,
        "p",
        tsLine("2026-11-13T10:00:01Z", "INFO booting")
            + tsLine("2026-11-13T10:00:02Z", "DEBUG noisy detail")
            + tsLine("2026-11-13T10:00:03Z", "WARN something smells")
            + tsLine("2026-11-13T10:00:04Z", "ERROR it broke"));

    subscribe(ns, Map.of("source", "pods", "name", "p", "level", "warn"));

    List<JsonNode> lines = drainLines(Duration.ofSeconds(3));
    assertThat(lines.stream().map(p -> p.get("line").asString()))
        .containsExactlyInAnyOrder("WARN something smells", "ERROR it broke");
    assertThat(lines.stream().map(p -> p.get("level").asString()))
        .containsExactlyInAnyOrder("WARN", "ERROR");
  }

  @Test
  void regex_and_time_filters_apply_before_delivery() throws Exception {
    String ns = "logs-filter";
    createPod(ns, "p", Map.of(), true);
    serveLog(
        ns,
        "p",
        tsLine("2026-11-13T10:00:06Z", "INFO request timeout on /api")
            + tsLine("2026-11-13T10:00:07Z", "INFO request ok on /api")
            + tsLine("2026-11-13T10:00:08Z", "WARN user timeout retrying")
            + tsLine("2026-11-13T10:00:11Z", "ERROR timeout past the window"));

    subscribe(
        ns,
        Map.of(
            "source", "pods",
            "name", "p",
            "pattern", "timeout",
            "since", "2026-11-13T10:00:05Z",
            "until", "2026-11-13T10:00:10Z"));

    List<JsonNode> lines = drainLines(Duration.ofSeconds(3));
    assertThat(lines.stream().map(p -> p.get("line").asString()))
        .containsExactlyInAnyOrder(
            "INFO request timeout on /api", "WARN user timeout retrying");
  }

  @Test
  void lines_arrive_in_emission_order_and_tail_is_bounded() throws Exception {
    String ns = "logs-order";
    createPod(ns, "p", Map.of(), true);
    StringBuilder body = new StringBuilder();
    for (int i = 1; i <= 10; i++) {
      body.append(tsLine("2026-11-13T10:00:" + String.format("%02d", i) + "Z",
          "INFO line-" + i));
    }
    serveLog(ns, "p", body.toString());

    subscribe(ns, Map.of("source", "pods", "name", "p"));

    List<String> seen = new ArrayList<>();
    List<Long> seqs = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      JsonNode payload = nextLine().get("payload");
      seen.add(payload.get("line").asString());
      seqs.add(payload.get("seq").asLong());
    }
    for (int i = 0; i < 10; i++) {
      assertThat(seen.get(i)).isEqualTo("INFO line-" + (i + 1));
    }
    // Per-pod sequence is dense and increasing.
    for (int i = 0; i < seqs.size(); i++) {
      assertThat(seqs.get(i)).isEqualTo(i + 1L);
    }

    // The historical bound reaches the API server as tailLines (default cap).
    RecordedRequest logRequest = null;
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(5)).toNanos();
    while (System.nanoTime() < deadline) {
      RecordedRequest r = cluster.takeRequest(500, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (r == null) {
        break;
      }
      if (r.getPath().contains("/log?")) {
        logRequest = r;
      }
    }
    assertThat(logRequest).as("a /log request hit the API server").isNotNull();
    assertThat(logRequest.getPath()).contains("tailLines=100");
  }

  @Test
  void tail_param_is_clamped_to_the_server_cap() throws Exception {
    String ns = "logs-cap";
    createPod(ns, "p", Map.of(), true);
    // expectation registered for the clamped bound
    cluster
        .expect()
        .get()
        .withPath(logPath(ns, "p", 1000))
        .andReturn(200, tsLine("2026-11-13T10:00:00Z", "INFO only"))
        .always();

    subscribe(ns, Map.of("source", "pods", "name", "p", "tail", 999999));

    JsonNode payload = nextLine().get("payload");
    assertThat(payload.get("line").asString()).isEqualTo("INFO only");

    RecordedRequest logRequest = null;
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(5)).toNanos();
    while (System.nanoTime() < deadline) {
      RecordedRequest r = cluster.takeRequest(500, java.util.concurrent.TimeUnit.MILLISECONDS);
      if (r == null) {
        break;
      }
      if (r.getPath().contains("/log?")) {
        logRequest = r;
      }
    }
    assertThat(logRequest).isNotNull();
    assertThat(logRequest.getPath()).contains("tailLines=1000");
  }

  @Test
  void unsubscribe_closes_upstream_streams() throws Exception {
    String ns = "logs-unsub";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    createPod(ns, "web-1", selector, true);
    serveLog(ns, "web-0", tsLine("2026-11-13T10:00:00Z", "INFO a"));
    serveLog(ns, "web-1", tsLine("2026-11-13T10:00:00Z", "INFO b"));

    Map<String, Object> params = Map.of("source", "deployments", "name", "web");
    subscribe(ns, params);
    await("log session started", Duration.ofSeconds(10),
        () -> logService.subscriptionCount() == 1);
    nextLine(); // delivery confirmed

    ws.send(subscription("unsubscribe", ns, params));
    await("log session released", Duration.ofSeconds(10),
        () -> logService.subscriptionCount() == 0);
    await("all upstream streams closed", Duration.ofSeconds(10),
        () -> logService.openStreamCount() == 0);
  }

  @Test
  void pod_stream_end_emits_a_stream_ended_notice() throws Exception {
    String ns = "logs-eof";
    createPod(ns, "p", Map.of(), true);
    serveLog(ns, "p", tsLine("2026-11-13T10:00:00Z", "INFO only line"));

    subscribe(ns, Map.of("source", "pods", "name", "p"));

    JsonNode line = nextLine().get("payload");
    assertThat(line.get("line").asString()).isEqualTo("INFO only line");

    JsonNode notice = nextNotice().get("payload");
    assertThat(notice.get("notice").asString()).isEqualTo("stream-ended");
    assertThat(notice.get("pod").asString()).isEqualTo("p");
  }

  @Test
  void controller_with_no_ready_pods_reports_it() throws Exception {
    String ns = "logs-empty";
    createDeployment(ns, "web", Map.of("app", "web"));
    createPod(ns, "web-0", Map.of("app", "web"), false); // exists but not ready

    subscribe(ns, Map.of("source", "deployments", "name", "web"));

    JsonNode notice = nextNotice().get("payload");
    assertThat(notice.get("notice").asString()).isEqualTo("no-ready-pods");
  }
}
