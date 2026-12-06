package io.github.fifty280.cluster.pilot.log;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.log.LogHistogramIT.TestBeans;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-205.1 — {@code GET /api/clusters/{ctx}/logs/histogram} reads a pod or
 * workload target's logs within {@code [since, until]} server-side, counts
 * lines per time bucket, and answers {@code {bucketStart, count}[]} —
 * bounded by a line cap and request timeout, with {@code truncated}
 * reported honestly when a bound cut the read short.
 *
 * <p>The mock API server runs the mixed dispatcher: explicit {@code /log}
 * expectations serve deterministic timestamped line bodies while CRUD
 * handles pod and workload fixtures. The endpoint is a scoped read —
 * allowed under every protection level (REQ-210.1); owner scoping comes
 * free from the {@code /api/clusters/{ctx}} route.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(TestBeans.class)
class LogHistogramIT {

  private static final Instant SINCE = Instant.parse("2026-11-15T10:00:00Z");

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
      return sourceOf(Map.of("ctx", cluster.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired LogHistogramService histogramService;

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
  }

  @AfterEach
  void tearDown() {
    adminClient.close();
    try {
      connections.disconnect("ctx");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // already disconnected by the test
    }
  }

  // ---------------------------------------------------------------- fixtures

  private static Pod pod(String ns, String name, Map<String, String> labels, boolean ready) {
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
   * The exact path the client emits for a non-follow
   * since+tail+timestamps log request (verified against fabric8's
   * PodOperationContext#getLogParameters ordering: pretty, container,
   * sinceSeconds, sinceTime — colons emitted raw — tailLines,
   * limitBytes, timestamps; {@code follow} is a watchLog-only param).
   */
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

  /** Serves {@code body} for a log read tailing exactly {@code tail} lines. */
  private void serveLog(String ns, String pod, String sinceTime, int tail, String body) {
    cluster
        .expect()
        .get()
        .withPath(logPath(ns, pod, sinceTime, tail))
        .andReturn(200, body)
        .always();
  }

  /**
   * Serves {@code body} for any tailLines request in
   * {@code [tailMax - slack, tailMax]} — workload pods are read in
   * informer order, so which tail budget each pod sees is not fixed.
   */
  private void serveLogForTailRange(
      String ns, String pod, String sinceTime, int tailMax, int slack, String body) {
    for (int tail = tailMax - slack; tail <= tailMax; tail++) {
      serveLog(ns, pod, sinceTime, tail, body);
    }
  }

  private static String tsLine(String timestamp, String line) {
    return timestamp + " " + line + "\n";
  }

  /** Waits until the session's pod informer sees the fixture pod. */
  private void awaitPodVisible(String ns, String name) {
    var session = connections.session("ctx").orElseThrow();
    await(
        "pod informer sees " + ns + "/" + name,
        Duration.ofSeconds(10),
        () ->
            session.list(Pod.class).stream()
                .anyMatch(
                    p ->
                        name.equals(p.getMetadata().getName())
                            && ns.equals(p.getMetadata().getNamespace())));
  }

  private void awaitDeploymentVisible(String ns, String name) {
    var session = connections.session("ctx").orElseThrow();
    await(
        "deployment informer sees " + ns + "/" + name,
        Duration.ofSeconds(10),
        () ->
            session.list(Deployment.class).stream()
                .anyMatch(
                    d ->
                        name.equals(d.getMetadata().getName())
                            && ns.equals(d.getMetadata().getNamespace())));
  }

  // ---------------------------------------------------------------- helpers

  private ResponseEntity<JsonNode> histogram(String query) {
    // URI.create keeps the query literal — ':' and '/' are legal query
    // characters, and this avoids the template handler's re-encoding.
    return restTemplate.getForEntity(
        java.net.URI.create(
            "http://127.0.0.1:" + port + "/api/clusters/ctx/logs/histogram?" + query),
        JsonNode.class);
  }

  private static long countSum(JsonNode body) {
    long sum = 0;
    for (JsonNode bucket : body.get("buckets")) {
      sum += bucket.get("count").asLong();
    }
    return sum;
  }

  private static List<Long> counts(JsonNode body) {
    return StreamSupport.stream(body.get("buckets").spliterator(), false)
        .map(b -> b.get("count").asLong())
        .toList();
  }

  private static List<String> bucketStarts(JsonNode body) {
    return StreamSupport.stream(body.get("buckets").spliterator(), false)
        .map(b -> b.get("bucketStart").asString())
        .toList();
  }

  // ------------------------------------------------------------------ tests

  /**
   * REQ-205.1 — the phase-gate leg: a fixture pod's N timestamped lines
   * spread over the range land one per bucket; the counts sum to N and
   * every bucket's {@code bucketStart} sits on its computed boundary.
   */
  @Test
  void buckets_sum_to_total() {
    String ns = "hist-sum";
    createPod(ns, "p1", Map.of("app", "web"), true);
    // 10 lines, one per 10s bucket, over [10:00:00, 10:01:40) in 10 buckets.
    Instant since = SINCE;
    Instant until = since.plusSeconds(100);
    StringBuilder body = new StringBuilder();
    for (int i = 0; i < 10; i++) {
      body.append(tsLine(since.plusSeconds(5 + 10L * i).toString(), "INFO line " + i));
    }
    serveLog(ns, "p1", since.toString(), histogramService.maxLines() + 1, body.toString());
    awaitPodVisible(ns, "p1");

    ResponseEntity<JsonNode> response =
        histogram(
            "target=pods/p1&namespace=" + ns
                + "&since=" + since
                + "&until=" + until
                + "&buckets=10");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode result = response.getBody();
    assertThat(result.get("truncated").asBoolean()).isFalse();
    assertThat(result.get("buckets")).hasSize(10);
    assertThat(countSum(result)).isEqualTo(10);
    // Boundary alignment: bucket i starts exactly since + i*10s and holds
    // the one line stamped inside it.
    for (int i = 0; i < 10; i++) {
      JsonNode bucket = result.get("buckets").get(i);
      assertThat(bucket.get("bucketStart").asString())
          .isEqualTo(since.plusSeconds(10L * i).toString());
      assertThat(bucket.get("count").asLong()).isEqualTo(1);
    }
  }

  /**
   * REQ-205.1 — uneven distribution lands on the right buckets: lines
   * stamped inside one bucket do not leak into neighbours, and a line
   * stamped exactly on a boundary opens the bucket it starts.
   */
  @Test
  void counts_align_to_bucket_boundaries() {
    String ns = "hist-bounds";
    createPod(ns, "p1", Map.of("app", "web"), true);
    // 4 buckets of 15s over [10:00:00, 10:01:00): b0 gets 3 lines (incl.
    // the since-boundary line), b1 none, b2 one exactly at its start, b3 one.
    String body =
        tsLine("2026-11-15T10:00:00Z", "INFO on since boundary")
            + tsLine("2026-11-15T10:00:05Z", "INFO a")
            + tsLine("2026-11-15T10:00:14Z", "INFO b")
            + tsLine("2026-11-15T10:00:30Z", "INFO on b2 boundary")
            + tsLine("2026-11-15T10:00:59Z", "INFO c");
    serveLog(ns, "p1", SINCE.toString(), histogramService.maxLines() + 1, body);
    awaitPodVisible(ns, "p1");

    ResponseEntity<JsonNode> response =
        histogram(
            "target=pods/p1&namespace=" + ns
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=4");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("buckets")).hasSize(4);
    assertThat(counts(response.getBody())).containsExactly(3L, 0L, 1L, 1L);
    assertThat(bucketStarts(response.getBody()))
        .containsExactly(
            "2026-11-15T10:00:00Z",
            "2026-11-15T10:00:15Z",
            "2026-11-15T10:00:30Z",
            "2026-11-15T10:00:45Z");
  }

  /**
   * REQ-205.1 — lines outside the range or with no timestamp prefix never
   * land in a bucket: an {@code until}-past line and an unparseable line
   * are read (they consume the read budget) but not counted.
   */
  @Test
  void out_of_range_and_untimestamped_lines_are_not_counted() {
    String ns = "hist-filter";
    createPod(ns, "p1", Map.of("app", "web"), true);
    String body =
        tsLine("2026-11-15T10:00:10Z", "INFO counted")
            + "no timestamp prefix here\n"
            + tsLine("2026-11-15T10:00:20Z", "INFO also counted")
            + tsLine("2026-11-15T10:05:00Z", "INFO past until");
    serveLog(ns, "p1", SINCE.toString(), histogramService.maxLines() + 1, body);
    awaitPodVisible(ns, "p1");

    ResponseEntity<JsonNode> response =
        histogram(
            "target=pods/p1&namespace=" + ns
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=6");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(countSum(response.getBody())).isEqualTo(2);
    assertThat(response.getBody().get("truncated").asBoolean()).isFalse();
  }

  /**
   * REQ-205.1 — a workload target resolves its ready pods through
   * {@link WorkloadPodResolver} and the histogram sums lines across every
   * one of them.
   */
  @Test
  void workload_target_sums_across_pods() {
    String ns = "hist-wl";
    Map<String, String> selector = Map.of("app", "web");
    createDeployment(ns, "web", selector);
    createPod(ns, "web-0", selector, true);
    createPod(ns, "web-1", selector, true);
    int tailMax = histogramService.maxLines() + 1;
    // Read order is informer order: serve each pod for any tail budget a
    // later position could compute (first pod: cap+1; second: minus the
    // first pod's lines).
    serveLogForTailRange(
        ns, "web-0", SINCE.toString(), tailMax, 10,
        tsLine("2026-11-15T10:00:05Z", "INFO w0-a")
            + tsLine("2026-11-15T10:00:15Z", "INFO w0-b"));
    serveLogForTailRange(
        ns, "web-1", SINCE.toString(), tailMax, 10,
        tsLine("2026-11-15T10:00:05Z", "INFO w1-a")
            + tsLine("2026-11-15T10:00:35Z", "INFO w1-b")
            + tsLine("2026-11-15T10:00:45Z", "INFO w1-c"));
    awaitPodVisible(ns, "web-0");
    awaitPodVisible(ns, "web-1");
    awaitDeploymentVisible(ns, "web");

    ResponseEntity<JsonNode> response =
        histogram(
            "target=deployments/web&namespace=" + ns
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=6");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode result = response.getBody();
    assertThat(result.get("truncated").asBoolean()).isFalse();
    assertThat(countSum(result)).isEqualTo(5);
    // Both 10:00:05 lines share bucket 0; the 10:00:15 line lands in
    // bucket 1; 10:00:35 in bucket 3; 10:00:45 in bucket 4.
    assertThat(counts(result)).containsExactly(2L, 1L, 0L, 1L, 1L, 0L);
  }

  /**
   * REQ-205.1 — the read is honestly bounded: a log with more in-range
   * lines than the service cap reports {@code truncated: true} and counts
   * at most the cap rather than pretending coverage.
   */
  @Test
  void line_cap_sets_truncated_flag() {
    String ns = "hist-cap";
    createPod(ns, "p1", Map.of("app", "web"), true);
    int cap = histogramService.maxLines();
    StringBuilder body = new StringBuilder(cap * 48);
    for (int i = 0; i < cap + 5; i++) {
      body.append(tsLine("2026-11-15T10:00:00Z", "INFO line " + i));
    }
    // The server-side bound is cap+1: the +1 probe line is what proves
    // more data existed than the cap covered.
    serveLog(ns, "p1", SINCE.toString(), cap + 1, body.toString());
    awaitPodVisible(ns, "p1");

    ResponseEntity<JsonNode> response =
        histogram(
            "target=pods/p1&namespace=" + ns
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=6");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode result = response.getBody();
    assertThat(result.get("truncated").asBoolean()).isTrue();
    assertThat(countSum(result)).isEqualTo(cap);
  }

  /**
   * REQ-205.1 — an empty ready set (unknown pod / pending pod) is a valid
   * empty histogram, not an error: zeroed buckets, not truncated — the
   * same "no-ready-pods" semantics the WS channel reports.
   */
  @Test
  void target_with_no_ready_pods_returns_zero_histogram() {
    String ns = "hist-empty";
    ResponseEntity<JsonNode> response =
        histogram(
            "target=pods/does-not-exist&namespace=" + ns
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=3");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode result = response.getBody();
    assertThat(result.get("buckets")).hasSize(3);
    assertThat(countSum(result)).isEqualTo(0);
    assertThat(result.get("truncated").asBoolean()).isFalse();
  }

  /**
   * REQ-205.1 — an unknown or unowned context is a 404 like every sibling
   * {@code /api/clusters/{ctx}} endpoint.
   */
  @Test
  void unknown_context_is_404() {
    ResponseEntity<JsonNode> response =
        restTemplate.getForEntity(
            "http://127.0.0.1:" + port
                + "/api/clusters/nope/logs/histogram?target=pods/p1&namespace=ns"
                + "&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=3",
            JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /**
   * REQ-205.1 — malformed requests fail validation with the codebase's
   * {@code {"error"}} 400 convention.
   */
  @Test
  void invalid_requests_are_400() {
    String range =
        "namespace=ns&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z&buckets=5";
    String instants =
        "namespace=ns&since=2026-11-15T10:00:00Z&until=2026-11-15T10:01:00Z";

    // missing/empty target
    assertThat(histogram(range).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=&" + range).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // target not in <kind>/<name> form
    assertThat(histogram("target=p1&" + range).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=pods/&" + range).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=pods/p1/extra&" + range).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // unknown source kind
    assertThat(histogram("target=foos/p1&" + range).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // missing namespace
    assertThat(histogram("target=pods/p1&" + instants.substring("namespace=ns&".length())
            + "&buckets=5").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // unparsable instants
    assertThat(
            histogram("target=pods/p1&namespace=ns&since=soon"
                    + "&until=2026-11-15T10:01:00Z&buckets=5")
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            histogram("target=pods/p1&namespace=ns"
                    + "&since=2026-11-15T10:00:00Z&until=later&buckets=5")
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // missing instants
    assertThat(histogram("target=pods/p1&namespace=ns&buckets=5").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // since >= until
    assertThat(
            histogram(
                    "target=pods/p1&namespace=ns&since=2026-11-15T10:01:00Z"
                        + "&until=2026-11-15T10:00:00Z&buckets=5")
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            histogram(
                    "target=pods/p1&namespace=ns&since=2026-11-15T10:00:00Z"
                        + "&until=2026-11-15T10:00:00Z&buckets=5")
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // buckets out of range / unparsable
    assertThat(histogram("target=pods/p1&" + instants + "&buckets=501").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=pods/p1&" + instants + "&buckets=0").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=pods/p1&" + instants + "&buckets=-3").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(histogram("target=pods/p1&" + instants + "&buckets=abc").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // and the body carries the error convention
    ResponseEntity<JsonNode> denied = histogram("target=p1&" + range);
    assertThat(denied.getBody().has("error")).isTrue();
  }
}
