package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.pf.PortForwardOpener;
import io.github.fifty280.cluster.pilot.pf.PortForwardService;
import io.github.fifty280.cluster.pilot.pf.ServiceTargetResolver;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * REQ-210.1 — phase-3 close-out mirror of {@code Phase2MutationPolicyIT}
 * (REQ-107): an enumerated matrix proving every endpoint phase 3 added
 * passes the existing mutation-policy enforcement.
 *
 * <p><b>Endpoints under test.</b>
 *
 * <ul>
 *   <li>{@code GET /api/clusters/{ctx}/search} (REQ-201.1) — scoped read;
 *   <li>{@code GET /api/clusters/{ctx}/logs/histogram} (REQ-205.1) — scoped
 *       read;
 *   <li>{@code GET /api/clusters/{ctx}/portforwards} — tunnel descriptor
 *       read incl. the retarget history fields (REQ-207.2 surface);
 *   <li>{@code GET|POST|DELETE /api/portforwards/saved[/{name}]}
 *       (REQ-206.2) — per-owner app state;
 *   <li>{@code POST /api/portforwards/saved/{name}/launch} (REQ-206.3) —
 *       the phase-3 <em>cluster</em> mutation: a real tunnel create gated
 *       by the explicit {@code ProtectedContextGuard} check that stands in
 *       for the interceptor coverage {@code /api/portforwards/**} misses.
 * </ul>
 *
 * <p><b>Divergence note (flagged for review).</b> REQ-210.1's verification
 * text reads "launch + saved-config writes denied under
 * read-only/protected-without-grant". The merged, reviewed REQ-206 design
 * ({@code IMPL-saved-pf-rest} design call, {@code REVIEW-saved-pf-rest}
 * approved twice, ConOps §3.4 "launching a tunnel from a saved config is a
 * normal tunnel create — mutation policy applies") scopes the gate to the
 * <em>cluster mutation</em>: saved-config POST/DELETE are per-owner
 * bookmark state — no session, no cluster write — and are intentionally
 * ungated. This matrix asserts the shipped contract verbatim: store
 * writes → {@code 201}/{@code 204} under every protection level, and the
 * one leg that can reach the cluster — launch → {@code 403
 * mutation_denied} without a grant. The end-to-end boundary is proven by
 * {@link #saved_write_then_launch_boundary_on_readonly}: an ungated store
 * write can never become a cluster mutation, because launch is denied.
 * If REQ-210.1's wording was meant literally (gate the bookmark writes
 * too), that is a production change beyond this test-only task — the legs
 * below flip to {@code 403} with a one-line expectation change.
 *
 * <p>The mixed dispatcher serves deterministic {@code /log} bodies for
 * the histogram leg while CRUD handles the fixtures; the saved-config
 * store is pointed at a temp file; the real {@link PortForwardService}
 * bean binds loopback sockets so a passed launch gate leaves observable
 * evidence ({@code SavedPortForwardsIT} precedent). The WS counterpart
 * (fan-in grant legs identical to exec) lives in {@code
 * Phase3EndpointScopingIT} / {@code WorkloadLogIT} (REQ-210.2).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(Phase3MutationPolicyIT.TestBeans.class)
@SuppressWarnings("unchecked") // Map bodies → typed reads
class Phase3MutationPolicyIT {

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  private static final List<String> CONTEXTS = List.of("ro", "locked", "open");

  private static final Instant SINCE = Instant.parse("2026-11-15T10:00:00Z");

  private static KubernetesMockServer cluster;
  private static KubernetesClient adminClient;
  private static Path storeFile;

  /** Loopback listeners the echo opener bound — denied launches must add none. */
  private static final List<LoopbackForward> echoes = new CopyOnWriteArrayList<>();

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
    adminClient = cluster.createClient();
  }

  @AfterAll
  static void stopCluster() {
    adminClient.close();
    shutdownQuietly(cluster);
  }

  @DynamicPropertySource
  static void storePath(DynamicPropertyRegistry registry) throws IOException {
    storeFile = Files.createTempDirectory("phase3-policy-it").resolve("portforwards.json");
    registry.add("clusterpilot.portforwards-path", () -> storeFile.toString());
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(
          Map.of(
              "ro", cluster.url("/"),
              "locked", cluster.url("/"),
              "open", cluster.url("/")));
    }

    /** The real service, opener seam bound to loopback sockets (PortForwardsIT precedent). */
    @Bean
    @Primary
    PortForwardService echoPortForwardService(
        ClusterConnectionManager connections,
        ConnectionOwnerResolver owners,
        ServiceTargetResolver resolver) {
      return new PortForwardService(
          connections,
          owners,
          resolver,
          (PortForwardOpener)
              (pod, remotePort, bindAddress, localPort) -> {
                LoopbackForward forward = new LoopbackForward(bindAddress, localPort);
                echoes.add(forward);
                return forward;
              });
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  @BeforeEach
  void connectAll() throws IOException {
    Files.deleteIfExists(storeFile);
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : CONTEXTS) {
      try {
        connections.disconnect(ctx);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
    echoes.forEach(LoopbackForward::close);
    echoes.clear();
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

  private void createPod(String ns, String name) {
    adminClient
        .pods()
        .inNamespace(ns)
        .resource(pod(ns, name, Map.of("app", "web"), true))
        .createOr(NonDeletingOperation::patch);
  }

  private void awaitPodVisible(String context, String ns, String name) {
    var session = connections.session(context).orElseThrow();
    await(
        "pod informer on " + context + " sees " + ns + "/" + name,
        Duration.ofSeconds(10),
        () ->
            session.list(Pod.class).stream()
                .anyMatch(
                    p ->
                        name.equals(p.getMetadata().getName())
                            && ns.equals(p.getMetadata().getNamespace())));
  }

  /**
   * The exact non-follow log path the histogram read emits for a pod
   * (verified ordering per {@code LogHistogramIT}): pretty, sinceTime,
   * tailLines, timestamps.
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

  /**
   * Serves {@code body} for a tailLines budget anywhere in
   * {@code [tailMax - slack, tailMax]} — the histogram's
   * {@code remaining+1} probe budget is an internal detail, so the leg
   * tolerates the neighborhood ({@code LogHistogramIT} precedent).
   */
  private void serveLogForTailRange(
      String ns, String pod, String sinceTime, int tailMax, int slack, String body) {
    for (int tail = tailMax - slack; tail <= tailMax; tail++) {
      cluster.expect().get().withPath(logPath(ns, pod, sinceTime, tail)).andReturn(200, body)
          .always();
    }
  }

  private static String tsLine(String timestamp, String line) {
    return timestamp + " " + line + "\n";
  }

  /**
   * The histogram fixture: pod {@code pf/p1} + a served 5-line log over
   * {@code [SINCE, SINCE+50s)} — one line per 10s bucket.
   */
  private void histogramFixture() {
    createPod("pf", "p1");
    Instant until = SINCE.plusSeconds(50);
    StringBuilder body = new StringBuilder();
    for (int i = 0; i < 5; i++) {
      body.append(tsLine(SINCE.plusSeconds(5 + 10L * i).toString(), "INFO line " + i));
    }
    // Default max-lines is 100_000 → the first pod's read budget is
    // 100_001; serve the neighborhood so a budget tweak can't flake the leg.
    serveLogForTailRange("pf", "p1", SINCE.toString(), 100_001, 5, body.toString());
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static Map<String, Object> configBody(
      String name, String context, String kind, String target) {
    return Map.of(
        "name", name,
        "context", context,
        "kind", kind,
        "namespace", "pf",
        "target", target,
        "remotePort", 8080);
  }

  private ResponseEntity<JsonNode> save(Map<String, ?> body) {
    return restTemplate.exchange(
        api("/api/portforwards/saved"), HttpMethod.POST, new HttpEntity<>(body), JsonNode.class);
  }

  private String unlock(String context) {
    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = (String) response.getBody().get("grant");
    assertThat(grant).isNotBlank();
    return grant;
  }

  private static void assertListenerOpen(int localPort) throws IOException {
    try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), localPort)) {
      assertThat(socket.isConnected()).isTrue();
    }
  }

  private static void assertPolicyDenied(
      ResponseEntity<Map<String, Object>> response, String context, String code) {
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", code)
        .containsEntry("context", context)
        .containsEntry("protection", "read_only".equals(code) ? "READ_ONLY" : "PROTECTED");
  }

  // ------------------------------------------------------------- REQ-210.1

  /**
   * The first matrix row (TDD guidance): a scoped read passes on a
   * read-only connection; the launch mutation on it is denied.
   */
  @Test
  void search_read_allowed_and_launch_denied_on_readonly() {
    ResponseEntity<JsonNode> search =
        restTemplate.getForEntity(api("/api/clusters/ro/search?q=p1"), JsonNode.class);
    assertThat(search.getStatusCode()).isEqualTo(HttpStatus.OK);

    createPod("pf", "p1");
    assertThat(save(configBody("web", "ro", "pod", "p1")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/portforwards/saved/web/launch"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertPolicyDenied(denied, "ro", "read_only");
  }

  // ---- the read matrix -------------------------------------------------------

  /**
   * One scoped read; {@code pathFor} takes the connection's context name
   * (saved-config routes are owner-scoped, not context-scoped — the param
   * is ignored there).
   */
  private record Read(String label, Function<String, String> pathFor) {
    @Override
    public String toString() {
      return label;
    }
  }

  /**
   * Every phase-3 read surface: the two scoped endpoints under
   * {@code /api/clusters/{ctx}}, the tunnel descriptor list (retarget
   * fields included), and the saved-config reads. Safe methods pass the
   * interceptor under every protection level — the expected answer is a
   * plain {@code 200} from the real handler.
   */
  static Stream<Read> reads() {
    return Stream.of(
        new Read("search", c -> "/api/clusters/" + c + "/search?q=p1"),
        new Read(
            "log histogram",
            c ->
                "/api/clusters/"
                    + c
                    + "/logs/histogram?target=pods/p1&namespace=pf&since="
                    + SINCE
                    + "&until="
                    + SINCE.plusSeconds(50)
                    + "&buckets=5"),
        new Read("tunnel descriptor list", c -> "/api/clusters/" + c + "/portforwards"),
        new Read("saved config list", c -> "/api/portforwards/saved"),
        new Read("saved config get", c -> "/api/portforwards/saved/read-cfg"));
  }

  @ParameterizedTest(name = "{0} → 200 under every protection level (open/ro/locked)")
  @MethodSource("reads")
  void reads_allowed_under_all_protection_levels(Read read) throws IOException {
    histogramFixture();
    assertThat(save(configBody("read-cfg", "open", "pod", "p1")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    for (String ctx : CONTEXTS) {
      awaitPodVisible(ctx, "pf", "p1");
      // URI.create keeps the histogram query literal (':' is legal in a
      // query; the template handler would re-encode it).
      ResponseEntity<JsonNode> response =
          restTemplate.exchange(
              java.net.URI.create(api(read.pathFor().apply(ctx))),
              HttpMethod.GET,
              null,
              JsonNode.class);
      assertThat(response.getStatusCode())
          .as("%s on %s must be a plain read (body: %s)", read.label(), ctx, response.getBody())
          .isEqualTo(HttpStatus.OK);
    }
  }

  // ---- the app-state write matrix ---------------------------------------------

  /**
   * One saved-config write; {@code pathFor} takes the leg's context (the
   * config body names it — app data, not a connection key).
   */
  private record AppWrite(
      String label,
      HttpMethod method,
      Function<String, String> pathFor,
      Function<String, Map<String, Object>> bodyFor,
      HttpStatus success) {
    @Override
    public String toString() {
      return label;
    }
  }

  /**
   * Saved-config POST/DELETE: per-owner app state (the store file), not
   * cluster mutations — intentionally ungated under every protection
   * level per the approved REQ-206.2 design (see the class javadoc for
   * the REQ-210.1 wording divergence). The legs assert the shipped
   * contract verbatim: {@code 201}/{@code 204} on read-only,
   * protected-locked, and open alike.
   */
  static Stream<AppWrite> appWrites() {
    return Stream.of(
        new AppWrite(
            "saved config save",
            HttpMethod.POST,
            c -> "/api/portforwards/saved",
            c -> configBody("save-" + c, c, "pod", "p1"),
            HttpStatus.CREATED),
        new AppWrite(
            "saved config delete",
            HttpMethod.DELETE,
            c -> "/api/portforwards/saved/del-" + c,
            null,
            HttpStatus.NO_CONTENT));
  }

  /**
   * Seed the fixtures an {@link AppWrite} leg needs on {@code ctx}: the
   * delete target config named after the leg ({@code del-<ctx>}). Seeding
   * uses the ungated route itself — persistence is per-owner app state.
   */
  private void seedAppWrites(String ctx) {
    assertThat(save(configBody("del-" + ctx, ctx, "pod", "p1")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
  }

  private ResponseEntity<Map<String, Object>> appWrite(
      String ctx, AppWrite write, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api(write.pathFor().apply(ctx)),
        write.method(),
        new HttpEntity<>(write.bodyFor == null ? null : write.bodyFor().apply(ctx), headers),
        new ParameterizedTypeReference<>() {});
  }

  /**
   * Store writes are ungated by design — a read-only or locked flag on a
   * connection does not cover per-owner bookmark state. Every leg must
   * succeed identically; the cluster boundary is proven separately by the
   * launch legs.
   */
  @ParameterizedTest(
      name = "{0} is admitted under every protection level (per-owner app state)")
  @MethodSource("appWrites")
  void saved_writes_are_ungated_app_state(AppWrite write) {
    for (String ctx : CONTEXTS) {
      seedAppWrites(ctx);
      assertThat(appWrite(ctx, write, null).getStatusCode())
          .as("%s on %s-context config — app state, no mutation gate", write.label(), ctx)
          .isEqualTo(write.success());
    }
  }

  /**
   * A presented grant changes nothing on the app-state routes either —
   * they never consult it.
   */
  @Test
  void saved_writes_ignore_the_grant_header() {
    String ctx = "locked";
    seedAppWrites(ctx);
    String grant = unlock(ctx);

    assertThat(appWrite(ctx, appWrites().findFirst().get(), grant).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            appWrite(ctx, appWrites().skip(1).findFirst().get(), grant).getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
  }

  /**
   * The enforcement boundary end to end: an ungated store write can mint
   * a config for a read-only connection, but launching it — the only leg
   * that reaches the cluster — is still denied. Ungated bookmarks create
   * no mutation bypass.
   */
  @Test
  void saved_write_then_launch_boundary_on_readonly() {
    createPod("pf", "p1");
    // The bookmark write itself is admitted — it is per-owner app state.
    assertThat(save(configBody("ro-cfg", "ro", "pod", "p1")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    // ...but the cluster mutation it would enable stays gated.
    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/portforwards/saved/ro-cfg/launch"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertPolicyDenied(denied, "ro", "read_only");
    assertThat(echoes).as("no listener was bound by the denied launch").isEmpty();
  }

  // ---- the launch (cluster mutation) matrix ------------------------------------

  /**
   * The one phase-3 cluster mutation: launch resolves the caller's
   * {@code (owner, config.context)} session and applies {@code
   * ProtectedContextGuard} explicitly — the same verdict {@code
   * MutationPolicyInterceptor} computes for in-scope routes.
   */
  private ResponseEntity<Map<String, Object>> launch(String name, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name + "/launch"),
        HttpMethod.POST,
        new HttpEntity<>(headers),
        new ParameterizedTypeReference<>() {});
  }

  private void seedLaunch(String name, String ctx) {
    assertThat(save(configBody(name, ctx, "pod", "p1")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
  }

  @Test
  void launch_denied_on_readonly_even_with_a_presented_grant() {
    createPod("pf", "p1");
    seedLaunch("launch-ro", "ro");

    assertPolicyDenied(launch("launch-ro", null), "ro", "read_only");
    // A presented (even forged) grant cannot unlock read-only.
    assertPolicyDenied(launch("launch-ro", "any-token"), "ro", "read_only");
    assertThat(echoes).as("no listener was bound by the denied launches").isEmpty();
  }

  @Test
  void launch_denied_on_protected_without_grant_and_bogus_grant() {
    createPod("pf", "p1");
    seedLaunch("launch-locked", "locked");

    assertPolicyDenied(launch("launch-locked", null), "locked", "locked");
    assertPolicyDenied(launch("launch-locked", "bogus-grant"), "locked", "locked");
    assertThat(echoes).isEmpty();
  }

  @Test
  void launch_allowed_on_protected_with_grant_binds_a_real_tunnel() throws IOException {
    createPod("pf", "p1");
    seedLaunch("launch-locked", "locked");

    String grant = unlock("locked");
    ResponseEntity<Map<String, Object>> launched = launch("launch-locked", grant);
    assertThat(launched.getStatusCode())
        .as("launch allowed with grant (body: %s)", launched.getBody())
        .isEqualTo(HttpStatus.CREATED);
    int localPort = ((Number) launched.getBody().get("localPort")).intValue();
    assertListenerOpen(localPort);
  }

  @Test
  void launch_allowed_on_open() throws IOException {
    createPod("pf", "p1");
    seedLaunch("launch-open", "open");

    ResponseEntity<Map<String, Object>> launched = launch("launch-open", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertListenerOpen(((Number) launched.getBody().get("localPort")).intValue());
  }

  /** Loopback {@link ServerSocket} standing in for a real Fabric8 {@link LocalPortForward}. */
  private static final class LoopbackForward implements LocalPortForward {
    private final ServerSocket server;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private volatile boolean alive = true;

    LoopbackForward(InetAddress bind, int localPort) throws IOException {
      server = new ServerSocket();
      server.bind(new InetSocketAddress(bind, localPort));
      Thread accept = new Thread(this::acceptLoop, "pf-policy3-it-accept-" + server.getLocalPort());
      accept.setDaemon(true);
      accept.start();
    }

    private void acceptLoop() {
      while (alive) {
        try {
          sockets.add(server.accept());
        } catch (IOException e) {
          return; // listener closed
        }
      }
    }

    @Override
    public InetAddress getLocalAddress() {
      return server.getInetAddress();
    }

    @Override
    public int getLocalPort() {
      return server.getLocalPort();
    }

    @Override
    public boolean isAlive() {
      return alive;
    }

    @Override
    public boolean errorOccurred() {
      return false;
    }

    @Override
    public Collection<Throwable> getClientThrowables() {
      return List.of();
    }

    @Override
    public Collection<Throwable> getServerThrowables() {
      return List.of();
    }

    @Override
    public void close() {
      alive = false;
      try {
        server.close();
      } catch (IOException ignored) {
      }
      for (Socket socket : sockets) {
        try {
          socket.close();
        } catch (IOException ignored) {
        }
      }
      sockets.clear();
    }
  }
}
