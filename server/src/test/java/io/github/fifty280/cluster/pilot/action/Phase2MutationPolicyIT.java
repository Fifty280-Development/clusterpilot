package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.helm.HelmBinaryResolver;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability;
import io.github.fifty280.cluster.pilot.pf.PortForwardOpener;
import io.github.fifty280.cluster.pilot.pf.PortForwardService;
import io.github.fifty280.cluster.pilot.pf.ServiceTargetResolver;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-107.1 — the phase-2 endpoint families inherit the phase-1 mutation
 * policy: every mutating HTTP request under {@code /api/clusters/{ctx}/…} is
 * gated by {@code MutationPolicyInterceptor} before its handler runs. This
 * suite proves the gate end-to-end on the real routes (not stubs):
 *
 * <ul>
 *   <li>{@code READ_ONLY} session → {@code 403 mutation_denied read_only} on
 *       port-forward POST/DELETE, all four helm op POSTs, the yaml diff/apply
 *       verbs, and the phase-1 action POSTs — the effectful path (listener
 *       bind, helm subprocess spawn) is asserted not to have run;
 *   <li>{@code PROTECTED}-and-locked → {@code 403 mutation_denied locked};
 *       presenting a live unlock grant ({@code POST …/unlock} →
 *       {@code X-Unlock-Grant}) admits the request to its handler;
 *   <li>{@code OPEN} → unaffected (baseline reachability).
 * </ul>
 *
 * <p>Legs that already live in feature ITs ({@code PortForwardsIT},
 * {@code HelmOpsIT}) are duplicated here deliberately: REQ-107 is the
 * single-suite proof that the policy covers <em>every</em> phase-2 family
 * uniformly. The WS exec counterpart is {@code ExecChannelIT} /
 * {@code ExecChannelHostedIT} (REQ-107.2).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@SuppressWarnings("unchecked") // Map bodies → typed reads
class Phase2MutationPolicyIT {

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  private static KubernetesMockServer cluster;
  private static KubernetesClient admin;
  private static Path stubHelm;

  /** Loopback listeners bound by the echo opener — leak net closed per test. */
  private static final List<LoopbackForward> echoes = new CopyOnWriteArrayList<>();

  @TempDir static Path stubDir;

  @BeforeAll
  static void startCluster() throws IOException {
    cluster = startMockServer();
    admin = cluster.createClient();
    // A stub `helm` that marks each invocation by op name, echoes one progress
    // line, and exits cleanly — the marker files are the proof a denied POST
    // never spawned the subprocess.
    stubHelm = stubDir.resolve("helm-stub.sh");
    Files.writeString(
        stubHelm,
        "#!/bin/sh\ntouch \""
            + stubDir.toString().replace('\\', '/')
            + "/helm-ran-$1\"\necho \"$1 done\"\nexit 0\n");
    setExecutable(stubHelm);
  }

  private static void setExecutable(Path path) throws IOException {
    try {
      Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwx------"));
    } catch (UnsupportedOperationException ignored) {
      path.toFile().setExecutable(true);
    }
  }

  @AfterAll
  static void stopCluster() {
    admin.close();
    shutdownQuietly(cluster);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      List<String> contexts = List.of("ro", "locked", "open");
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return contexts.stream()
              .map(c -> new ContextInfo(c, cluster.url("/"), false))
              .toList();
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return contexts.contains(contextName)
              ? Optional.of(
                  kubeconfigYaml(contextName, cluster.url("/"))
                      .getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }

    /** Resolver that always reports the stub script — no download, no PATH probe. */
    @Bean
    @Primary
    HelmBinaryResolver stubHelmResolver() {
      return new HelmBinaryResolver("0.0.0", Path.of("/no-such-dir"), "http://127.0.0.1:1") {
        @Override
        public synchronized HelmAvailability resolve() {
          return new HelmAvailability(
              true, stubHelm.toString(), HelmAvailability.Source.PATH, "v9.9.9");
        }
      };
    }

    /**
     * The real service with the opener seam bound to loopback sockets — a
     * granted POST answers a descriptor for a real listener (and binds it;
     * the bound socket is itself the "handler ran" proof for pf creates).
     */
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
  void connectAll() {
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));

    // Fixtures the allowed legs act on (recreated per test — actions delete
    // consumes its target and PATCH mutates it).
    admin
        .pods()
        .inNamespace("pfns")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("p1")
                .withNamespace("pfns")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .endSpec()
                .build())
        .createOr(NonDeletingOperation::patch);
    configMap("cm1", "ns", Map.of("k", "v"));
    configMap("cmk", "ns", Map.of("k", "v"));
    admin
        .apps()
        .deployments()
        .inNamespace("ns")
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName("d1")
                .withNamespace("ns")
                .endMetadata()
                .withNewSpec()
                .withReplicas(1)
                .withNewSelector()
                .addToMatchLabels("app", "d1")
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels("app", "d1")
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
        .createOr(NonDeletingOperation::patch);

    // Per-invocation marker bookkeeping: an allowed leg leaves helm-ran-*
    // files, so denied legs must compare against a clean slate.
    try (Stream<Path> files = Files.list(stubDir)) {
      for (Path marker :
          files
              .filter(f -> f.getFileName().toString().startsWith("helm-ran-"))
              .toList()) {
        Files.deleteIfExists(marker);
      }
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : List.of("ro", "locked", "open")) {
      try {
        connections.disconnect(ctx);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already gone
      }
    }
    echoes.forEach(LoopbackForward::close);
    echoes.clear();
  }

  private static void configMap(String name, String namespace, Map<String, String> data) {
    admin
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withData(data)
                .build())
        .createOr(NonDeletingOperation::patch);
  }

  // ---- the mutation matrix ---------------------------------------------------

  /** One mutating phase-2 request; {@code success} is the handler's answer when the gate passes. */
  private record Mutation(
      String label, HttpMethod method, String suffix, Map<String, Object> body, HttpStatus success) {
    @Override
    public String toString() {
      return label;
    }
  }

  private static final Map<String, Object> PF_CREATE_BODY =
      Map.of("kind", "pods", "namespace", "pfns", "name", "p1", "remotePort", 8080);

  private static final String SUBMITTED_CM_YAML =
      """
      apiVersion: v1
      kind: ConfigMap
      metadata:
        name: cm1
        namespace: ns
      data:
        k: v9
      """;

  /**
   * Every mutating route family phase 2 added (or re-exposed) under
   * {@code /api/clusters/{ctx}/}: port-forwards, helm writes, yaml apply +
   * diff-preview POST, and the phase-1 action POSTs (scale/delete). The pf
   * DELETE leg addresses a never-created tunnel, so its "gate passed" answer
   * is the handler's own 404 — the dedicated lifecycle test below proves the
   * real create→terminate path under a grant.
   */
  static Stream<Mutation> mutations() {
    return Stream.of(
        new Mutation(
            "portforward create", HttpMethod.POST, "/portforwards", PF_CREATE_BODY,
            HttpStatus.CREATED),
        new Mutation(
            "portforward terminate", HttpMethod.DELETE, "/portforwards/tunnel-x", null,
            HttpStatus.NOT_FOUND),
        new Mutation(
            "helm install",
            HttpMethod.POST,
            "/helm/install",
            Map.of("name", "wp", "namespace", "apps", "chart", "bitnami/wordpress"),
            HttpStatus.ACCEPTED),
        new Mutation(
            "helm upgrade",
            HttpMethod.POST,
            "/helm/upgrade",
            Map.of("name", "wp", "namespace", "apps", "chart", "bitnami/wordpress"),
            HttpStatus.ACCEPTED),
        new Mutation(
            "helm rollback",
            HttpMethod.POST,
            "/helm/rollback",
            Map.of("name", "wp", "namespace", "apps", "revision", 2),
            HttpStatus.ACCEPTED),
        new Mutation(
            "helm uninstall",
            HttpMethod.POST,
            "/helm/uninstall",
            Map.of("name", "wp", "namespace", "apps"),
            HttpStatus.ACCEPTED),
        new Mutation(
            "yaml apply",
            HttpMethod.PATCH,
            "/kinds/configmaps/cm1/yaml?namespace=ns",
            Map.of("patch", Map.of("data", Map.of("k", "patched"))),
            HttpStatus.OK),
        new Mutation(
            "yaml diff preview",
            HttpMethod.POST,
            "/kinds/configmaps/cm1/yaml/diff?namespace=ns",
            Map.of("yaml", SUBMITTED_CM_YAML),
            HttpStatus.OK),
        new Mutation(
            "action scale",
            HttpMethod.POST,
            "/kinds/deployments/ns/d1/scale",
            Map.of("replicas", 3),
            HttpStatus.OK),
        new Mutation(
            "action delete",
            HttpMethod.POST,
            "/kinds/configmaps/ns/cmk/delete",
            Map.of(),
            HttpStatus.OK));
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<Map<String, Object>> mutate(
      String context, Mutation mutation, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        url("/api/clusters/" + context + mutation.suffix()),
        mutation.method(),
        new HttpEntity<>(mutation.body(), headers),
        new ParameterizedTypeReference<>() {});
  }

  private String unlock(String context) {
    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            url("/api/clusters/" + context + "/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = (String) response.getBody().get("grant");
    assertThat(grant).isNotBlank();
    return grant;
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

  /**
   * The observable side effects a passed gate would leave: an echo listener
   * (pf creates) or a {@code helm-ran-*} marker (helm subprocess). Denied
   * legs must leave neither.
   */
  private void assertNoHandlerSideEffects() {
    assertThat(echoes).as("no listener was bound by a denied pf create").isEmpty();
    try (Stream<Path> files = Files.list(stubDir)) {
      assertThat(files.map(f -> f.getFileName().toString()))
          .as("no helm subprocess ran for a denied write")
          .noneMatch(n -> n.startsWith("helm-ran-"));
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  // ------------------------------------------------------------- REQ-107.1

  @ParameterizedTest(name = "{0} → 403 mutation_denied on a read-only connection")
  @MethodSource("mutations")
  void mutation_denied_on_readonly(Mutation mutation) {
    ResponseEntity<Map<String, Object>> denied = mutate("ro", mutation, null);
    assertPolicyDenied(denied, "ro", "read_only");

    // A presented (even forged) grant cannot unlock read-only.
    assertPolicyDenied(mutate("ro", mutation, "any-token"), "ro", "read_only");

    assertNoHandlerSideEffects();
  }

  @ParameterizedTest(name = "{0} → 403 mutation_denied on a locked protected connection")
  @MethodSource("mutations")
  void mutation_denied_on_protected_without_grant(Mutation mutation) {
    assertPolicyDenied(mutate("locked", mutation, null), "locked", "locked");
    assertNoHandlerSideEffects();
  }

  @ParameterizedTest(name = "{0} reaches its handler on a protected connection with a grant")
  @MethodSource("mutations")
  void mutation_allowed_on_protected_with_grant(Mutation mutation) {
    String grant = unlock("locked");

    ResponseEntity<Map<String, Object>> permitted = mutate("locked", mutation, grant);

    assertThat(permitted.getStatusCode())
        .as("%s allowed with grant (body: %s)", mutation.label(), permitted.getBody())
        .isEqualTo(mutation.success());
  }

  @ParameterizedTest(name = "{0} unaffected on an open connection")
  @MethodSource("mutations")
  void mutation_allowed_on_open(Mutation mutation) {
    ResponseEntity<Map<String, Object>> permitted = mutate("open", mutation, null);
    assertThat(permitted.getStatusCode())
        .as("%s allowed on open (body: %s)", mutation.label(), permitted.getBody())
        .isEqualTo(mutation.success());
  }

  @Test
  void bogus_grant_does_not_unlock() {
    ResponseEntity<Map<String, Object>> denied =
        mutate("locked", mutations().filter(m -> m.label().equals("helm install")).findFirst().get(), "bogus-grant");
    assertPolicyDenied(denied, "locked", "locked");
    assertNoHandlerSideEffects();
  }

  /**
   * The granted create→terminate lifecycle: the DELETE leg of the matrix
   * (above) uses a never-created id, so this test exercises terminate's
   * success path under a grant — descriptor + listener both go away.
   */
  @Test
  void portforward_grant_permits_create_then_terminate() throws IOException {
    String grant = unlock("locked");
    Mutation create =
        mutations().filter(m -> m.label().equals("portforward create")).findFirst().get();

    ResponseEntity<Map<String, Object>> created = mutate("locked", create, grant);
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    String id = (String) created.getBody().get("id");
    int localPort = (Integer) created.getBody().get("localPort");
    try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), localPort)) {
      assertThat(socket.isConnected()).isTrue();
    }

    Mutation terminate =
        new Mutation(
            "portforward terminate", HttpMethod.DELETE, "/portforwards/" + id, null,
            HttpStatus.NO_CONTENT);
    assertThat(mutate("locked", terminate, grant).getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
  }

  /** Granted helm writes really spawn the subprocess — the marker proves it. */
  @Test
  void helm_write_with_grant_runs_the_subprocess() throws Exception {
    String grant = unlock("locked");
    Mutation install =
        mutations().filter(m -> m.label().equals("helm install")).findFirst().get();

    assertThat(mutate("locked", install, grant).getStatusCode())
        .isEqualTo(HttpStatus.ACCEPTED);

    // The stub completes immediately; wait a beat for the executor to run it.
    long deadline = System.nanoTime() + timeout(java.time.Duration.ofSeconds(10)).toNanos();
    while (!Files.exists(stubDir.resolve("helm-ran-install")) && System.nanoTime() < deadline) {
      Thread.sleep(25);
    }
    assertThat(stubDir.resolve("helm-ran-install")).exists();
  }

  /** Loopback {@link ServerSocket} standing in for a real Fabric8 {@link LocalPortForward}. */
  private static final class LoopbackForward implements LocalPortForward {
    private final ServerSocket server;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private volatile boolean alive = true;

    LoopbackForward(InetAddress bind, int localPort) throws IOException {
      server = new ServerSocket();
      server.bind(new InetSocketAddress(bind, localPort));
      Thread accept = new Thread(this::acceptLoop, "pf-policy-it-accept-" + server.getLocalPort());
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
