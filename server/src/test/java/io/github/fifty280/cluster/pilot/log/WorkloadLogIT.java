package io.github.fifty280.cluster.pilot.log;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.log.WorkloadLogIT.TestBeans;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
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
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;

/**
 * REQ-204.2/REQ-204.3 — workload-source log fan-in on the {@code logs} WS
 * channel: one subscription resolves a workload's ready pods from informer
 * caches, streams one merged channel of {@code pod}-tagged frames, and keeps
 * the fan-in alive across membership churn — pods joining the ready set open
 * new substreams, pods leaving it (deleted, unready) lose theirs, all
 * without the client re-subscribing.
 *
 * <p>REQ-210.2 legs: a workload-source {@code logs} subscribe gates through
 * the same mutation policy as {@code exec} ({@code LogChannelPolicy}) —
 * read-only and locked-without-grant contexts deny it; pod-source
 * subscriptions stay plain reads.
 */
@AutoConfigureTestRestTemplate
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(TestBeans.class)
class WorkloadLogIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final List<String> CONTEXTS = List.of("ctx", "ro", "locked");

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    Map<io.fabric8.mockwebserver.ServerRequest, Queue<io.fabric8.mockwebserver.ServerResponse>>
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
      return sourceOf(
          Map.of(
              "ctx", cluster.url("/"),
              "ro", cluster.url("/"),
              "locked", cluster.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired TestRestTemplate restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired LogService logService;

  private KubernetesClient adminClient;
  private WsTestClient ws;

  @BeforeEach
  void connectClusters() {
    adminClient = cluster.createClient();
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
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
    for (String context : CONTEXTS) {
      try {
        connections.disconnect(context);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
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
      status.setPhase("Running");
    }
    pod.setStatus(status);
    return pod;
  }

  private void createPod(String ns, String name, Map<String, String> labels, boolean ready) {
    adminClient.pods().inNamespace(ns).resource(pod(ns, name, labels, ready)).create();
  }

  private void createOwnedPod(
      String ns, String name, Map<String, String> labels, boolean ready, OwnerReference owner) {
    var builder =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .withLabels(labels)
            .withOwnerReferences(owner)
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
      status.setPhase("Running");
    }
    pod.setStatus(status);
    adminClient.pods().inNamespace(ns).resource(pod).create();
  }

  private static OwnerReference ownerRef(String kind, String name) {
    return new OwnerReferenceBuilder()
        .withApiVersion("batch/v1")
        .withKind(kind)
        .withName(name)
        .withUid("uid-" + name)
        .build();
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

  private void createJob(String ns, String name) {
    adminClient
        .batch()
        .v1()
        .jobs()
        .inNamespace(ns)
        .resource(
            new JobBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .endMetadata()
                .withNewSpec()
                .withNewTemplate()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .withRestartPolicy("Never")
                .endSpec()
                .endTemplate()
                .endSpec()
                .build())
        .create();
  }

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

  private static String subscription(
      String type, String context, String namespace, Map<String, Object> params) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "logs");
    if (context != null) {
      node.put("context", context);
    }
    if (namespace != null) {
      node.put("namespace", namespace);
    }
    if (params != null) {
      node.set("params", MAPPER.valueToTree(params));
    }
    return node.toString();
  }

  private void subscribe(String namespace, Map<String, Object> params) throws IOException {
    subscribe("ctx", namespace, params);
  }

  private void subscribe(String context, String namespace, Map<String, Object> params)
      throws IOException {
    ws.send(subscription("subscribe", context, namespace, params));
    JsonNode ack = nextAck();
    assertThat(ack.get("type").asText()).as("ack frame: %s", ack).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("logs");
  }

  /**
   * Next ack-type frame. {@code connection-status} frames published by
   * {@code @BeforeEach}'s connect transitions can reach a freshly attached
   * session ahead of the subscribe ack — skip anything that is not an ack.
   */
  private JsonNode nextAck() {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    List<JsonNode> skipped = new ArrayList<>();
    try {
      while (System.nanoTime() < deadline) {
        JsonNode frame = ws.pollFrame(Duration.ofMillis(200));
        if (frame == null) {
          continue;
        }
        String type = frame.path("type").asText();
        if (type.equals("subscribed") || type.equals("error")) {
          return frame;
        }
        skipped.add(frame);
      }
      throw new AssertionError("timed out waiting for subscribe ack");
    } finally {
      skipped.forEach(ws::releaseFrame);
    }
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
      if ("log".equals(frame.path("type").asText())
          && payload != null
          && !payload.hasNonNull("notice")) {
        lines.add(payload);
      }
    }
    return lines;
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

  private ClusterSession sessionOf(String context) {
    return connections.session(context).orElseThrow();
  }

  // ------------------------------------------------------------------ tests

  /**
   * REQ-204.2 — one workload subscription fans in one substream per ready
   * pod; every merged frame carries its emitting pod in {@code payload.pod}
   * (and the frame's {@code kind} slot).
   */
  @Test
  void fanin_two_pods_tagged_frames() throws Exception {
    String ns = "wl-fanin";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    createPod(ns, "web-1", selector, true);
    serveLog(ns, "web-0", tsLine("2026-11-15T10:00:00Z", "INFO from web-0"));
    serveLog(ns, "web-1", tsLine("2026-11-15T10:00:00Z", "INFO from web-1"));

    subscribe(ns, Map.of("source", "deployments", "name", "web"));

    JsonNode first = nextLine();
    JsonNode second = nextLine();
    assertThat(
            List.of(
                first.get("payload").get("pod").asText(),
                second.get("payload").get("pod").asText()))
        .containsExactlyInAnyOrder("web-0", "web-1");
    // Per-pod attribution: the frame kind slot also names the emitting pod.
    assertThat(
            List.of(first.get("kind").asText(), second.get("kind").asText()))
        .containsExactlyInAnyOrder("web-0", "web-1");
  }

  /**
   * REQ-204.2 — the last unsubscribe tears down every upstream substream AND
   * the pod-membership delta listener attached for the workload source.
   */
  @Test
  void unsubscribe_tears_down_streams_and_delta_listener() throws Exception {
    String ns = "wl-unsub";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    createPod(ns, "web-1", selector, true);
    serveLog(ns, "web-0", tsLine("2026-11-15T10:00:00Z", "INFO a"));
    serveLog(ns, "web-1", tsLine("2026-11-15T10:00:00Z", "INFO b"));

    Map<String, Object> params = Map.of("source", "deployments", "name", "web");
    subscribe(ns, params);
    await(
        "workload pod delta listener attached",
        Duration.ofSeconds(10),
        () -> sessionOf("ctx").hasDeltaListeners("pods"));
    nextLine(); // delivery confirmed

    ws.send(subscription("unsubscribe", "ctx", ns, params));
    await(
        "log session released",
        Duration.ofSeconds(10),
        () -> logService.subscriptionCount() == 0);
    await(
        "all upstream streams closed",
        Duration.ofSeconds(10),
        () -> logService.openStreamCount() == 0);
    await(
        "pod delta listener detached",
        Duration.ofSeconds(10),
        () -> !sessionOf("ctx").hasDeltaListeners("pods"));
  }

  /**
   * REQ-204.3 — pod informer deltas reconcile membership mid-stream: a
   * deleted pod's substream closes while a newly-ready replacement opens a
   * substream on the same channel — the subscription survives the rollout.
   */
  @Test
  void membership_churn_opens_and_closes_substreams_mid_stream() throws Exception {
    String ns = "wl-churn";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    serveLog(ns, "web-0", tsLine("2026-11-15T10:00:00Z", "INFO web-0 only"));
    serveLog(
        ns,
        "web-1",
        tsLine("2026-11-15T10:00:00Z", "INFO web-1 first")
            + tsLine("2026-11-15T10:00:01Z", "INFO web-1 second"));

    subscribe(ns, Map.of("source", "deployments", "name", "web"));
    assertThat(nextLine().get("payload").get("pod").asText()).isEqualTo("web-0");
    long alreadyOpened = logService.streamsOpenedTotal();

    // A rollout mid-stream: web-0 is deleted, web-1 comes up ready.
    adminClient.pods().inNamespace(ns).withName("web-0").delete();
    createPod(ns, "web-1", selector, true);

    // The replacement joins the fan-in on the same channel...
    JsonNode joined = nextLine().get("payload");
    assertThat(joined.get("pod").asText()).isEqualTo("web-1");
    assertThat(joined.get("line").asText()).isEqualTo("INFO web-1 first");
    await(
        "exactly one new substream opened for the replacement",
        Duration.ofSeconds(10),
        () -> logService.streamsOpenedTotal() - alreadyOpened == 1);

    // ...the dead pod's substream is closed (not merely ended)...
    await(
        "departed pod's substream closed — only web-1's remains live",
        Duration.ofSeconds(10),
        () -> logService.liveSubstreamCount() == 1);

    // ...and the subscription itself survives: no re-subscribe needed for
    // web-1's later lines.
    assertThat(logService.subscriptionCount()).isEqualTo(1);
    List<JsonNode> later = drainLines(Duration.ofSeconds(2));
    assertThat(later.stream().map(p -> p.get("pod").asText()))
        .contains("web-1")
        .doesNotContain("web-0");
  }

  /**
   * REQ-204.1 — a Job is selector-less; its pods resolve through the
   * owner-reference chain read from the informer caches.
   */
  @Test
  void job_source_resolves_owner_chained_pods() throws Exception {
    String ns = "wl-job";
    createJob(ns, "migrate");
    createOwnedPod(
        ns, "migrate-abc", Map.of("job-name", "migrate"), true, ownerRef("Job", "migrate"));
    serveLog(ns, "migrate-abc", tsLine("2026-11-15T10:00:00Z", "INFO migrating"));

    subscribe(ns, Map.of("source", "jobs", "name", "migrate"));

    JsonNode line = nextLine().get("payload");
    assertThat(line.get("pod").asText()).isEqualTo("migrate-abc");
    assertThat(line.get("line").asText()).isEqualTo("INFO migrating");
  }

  /**
   * REQ-204.3 — an initially-empty ready set emits {@code no-ready-pods} but
   * the membership listener stays live: a pod that becomes ready later
   * joins the fan-in without a re-subscribe.
   */
  @Test
  void no_ready_pods_notice_then_late_ready_pod_opens_a_substream() throws Exception {
    String ns = "wl-empty";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, false); // exists but not Ready
    serveLog(ns, "web-0", tsLine("2026-11-15T10:00:00Z", "INFO late line"));

    subscribe(ns, Map.of("source", "deployments", "name", "web"));

    JsonNode notice = nextNotice().get("payload");
    assertThat(notice.get("notice").asText()).isEqualTo("no-ready-pods");

    // The pod goes Ready — the UPDATE delta must open its substream.
    Pod ready = pod(ns, "web-0", selector, true);
    adminClient.pods().inNamespace(ns).resource(ready).update();

    JsonNode line = nextLine().get("payload");
    assertThat(line.get("pod").asText()).isEqualTo("web-0");
    assertThat(line.get("line").asText()).isEqualTo("INFO late line");
  }

  /**
   * FIX-review important-1 — a workload subscribe whose {@code source}
   * names no supported kind must fail with {@code invalid-request} AND
   * leave no pod-membership delta listener behind: the session stays in
   * {@code sessions} until unsubscribe, so a leaked listener would re-run
   * the same failing resolve on every pod delta forever.
   */
  @Test
  void invalid_workload_source_leaves_no_delta_listener() throws Exception {
    String ns = "wl-badsrc";

    subscribe(ns, Map.of("source", "cronjobs", "name", "nope"));

    JsonNode notice = nextNotice().get("payload");
    assertThat(notice.get("notice").asText()).isEqualTo("invalid-request");
    // The notice is emitted after start() unwinds — by then any attach
    // must already have been backed out.
    await(
        "failed subscribe left no pod delta listener",
        Duration.ofSeconds(5),
        () -> !sessionOf("ctx").hasDeltaListeners("pods"));
  }

  /**
   * FIX-review important-3 — a dropped follow on a pod that stays Ready
   * and wanted must be re-opened by the next reconcile: a transient
   * upstream EOF fires no membership change, so a reconcile that keys
   * liveness on the pod-name map alone would keep the dead substream
   * forever and that pod's logs would silently stop.
   */
  @Test
  void dropped_follow_on_a_still_ready_pod_reopens_on_the_next_delta() throws Exception {
    String ns = "wl-reopen";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    // The first follow serves one line then EOFs; the follow a reconcile
    // re-opens hits the always-expectation — a distinct line proves the
    // substream restarted.
    cluster
        .expect()
        .get()
        .withPath(logPath(ns, "web-0", 100))
        .andReturn(200, tsLine("2026-11-15T10:00:00Z", "INFO first follow"))
        .once();
    serveLog(ns, "web-0", tsLine("2026-11-15T10:00:01Z", "INFO second follow"));

    subscribe(ns, Map.of("source", "deployments", "name", "web"));
    assertThat(nextLine().get("payload").get("line").asText())
        .isEqualTo("INFO first follow");
    await(
        "first follow reached EOF and marked its stream ended",
        Duration.ofSeconds(10),
        () -> logService.openStreamCount() == 0);

    // Same pod, still Ready and wanted — an UPDATE delta must reconcile
    // the ended follow back open.
    Pod bumped = pod(ns, "web-0", selector, true);
    bumped.getMetadata().setAnnotations(Map.of("bump", "1"));
    adminClient.pods().inNamespace(ns).resource(bumped).update();

    JsonNode line = nextLine().get("payload");
    assertThat(line.get("pod").asText()).isEqualTo("web-0");
    assertThat(line.get("line").asText()).isEqualTo("INFO second follow");
  }

  /**
   * FIX-review important-3 — a same-name pod replacement (the StatefulSet
   * recycle shape: DELETE+ADD of {@code db-0} that can coalesce into one
   * reconcile pass) must reopen the substream even though the pod name
   * never leaves the wanted set — the stored stream's uid no longer
   * matches the resolved pod's.
   */
  @Test
  void same_name_pod_replacement_reopens_its_substream() throws Exception {
    String ns = "wl-recycle";
    Map<String, String> selector = Map.of("app", "db");
    createDeployment(ns, "db", selector);
    createPod(ns, "db-0", selector, true);
    cluster
        .expect()
        .get()
        .withPath(logPath(ns, "db-0", 100))
        .andReturn(200, tsLine("2026-11-15T10:00:00Z", "INFO generation one"))
        .once();
    serveLog(ns, "db-0", tsLine("2026-11-15T10:00:01Z", "INFO generation two"));

    subscribe(ns, Map.of("source", "deployments", "name", "db"));
    assertThat(nextLine().get("payload").get("line").asText())
        .isEqualTo("INFO generation one");
    await(
        "first generation's follow ended",
        Duration.ofSeconds(10),
        () -> logService.openStreamCount() == 0);

    // Same-name DELETE+ADD — the mock API server assigns the new object a
    // fresh uid.
    adminClient.pods().inNamespace(ns).withName("db-0").delete();
    createPod(ns, "db-0", selector, true);

    JsonNode line = nextLine().get("payload");
    assertThat(line.get("pod").asText()).isEqualTo("db-0");
    assertThat(line.get("line").asText()).isEqualTo("INFO generation two");
  }

  // ---------------------------------------------------------- policy legs

  /**
   * REQ-210.2 — a workload-source logs subscribe is a fan-in mutation gate:
   * read-only contexts deny it like {@code exec}.
   */
  @Test
  void workload_subscribe_denied_on_readonly_context() throws Exception {
    ws.send(
        subscription(
            "subscribe", "ro", "ns", Map.of("source", "deployments", "name", "web")));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText()).contains("read-only");
  }

  /** REQ-210.2 — an unknown context denies the workload subscribe outright. */
  @Test
  void workload_subscribe_on_unknown_context_denied() throws Exception {
    ws.send(
        subscription(
            "subscribe", "ghost", "ns", Map.of("source", "deployments", "name", "web")));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
  }

  /**
   * REQ-210.2 — locked contexts gate the fan-in on {@code params.grant},
   * exactly like {@code exec}: denied without, denied with a bogus grant,
   * allowed with a live unlock grant.
   */
  @Test
  void workload_subscribe_denied_on_protected_without_grant_allowed_with_grant()
      throws Exception {
    ws.send(
        subscription(
            "subscribe", "locked", "ns", Map.of("source", "deployments", "name", "web")));
    JsonNode denial = ws.nextFrame("denial frame");
    assertThat(denial.get("type").asText()).isEqualTo("error");
    assertThat(denial.at("/payload/message").asText())
        .contains("locked")
        .contains("params." + LogChannelPolicy.GRANT_PARAM);

    ws.send(
        subscription(
            "subscribe",
            "locked",
            "ns",
            Map.of("source", "deployments", "name", "web", "grant", "bogus")));
    assertThat(ws.nextFrame("denial frame").get("type").asText()).isEqualTo("error");

    String grant = unlock("locked");
    ws.send(
        subscription(
            "subscribe",
            "locked",
            "ns",
            Map.of("source", "deployments", "name", "web", "grant", grant)));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("logs");
  }

  /**
   * REQ-210.2 — pod-source subscriptions stay ungated plain reads even on a
   * read-only connection; only workload fan-in carries the grant rules.
   */
  @Test
  void pod_source_subscribe_is_a_plain_read_on_readonly_context() throws Exception {
    ws.send(
        subscription("subscribe", "ro", "ns", Map.of("source", "pods", "name", "p")));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asText()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asText()).isEqualTo("logs");
  }
}
