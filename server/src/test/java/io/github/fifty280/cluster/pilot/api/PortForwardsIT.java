package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.pf.PortForwardOpener;
import io.github.fifty280.cluster.pilot.pf.PortForwardService;
import io.github.fifty280.cluster.pilot.pf.ServiceTargetResolver;
import io.github.fifty280.cluster.pilot.pf.dto.TunnelDescriptor;
import io.fabric8.kubernetes.api.model.EndpointsBuilder;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.discovery.v1.EndpointSliceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Collection;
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
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-101.3 — the port-forward REST lifecycle:
 * {@code POST|GET|DELETE /api/clusters/{ctx}/portforwards} returning
 * {@link TunnelDescriptor}s. The real {@link PortForwardService} bean is
 * swapped for one whose {@link PortForwardOpener} binds a real loopback
 * {@link ServerSocket}, so the gate — "descriptor on POST+GET, listener
 * closes on DELETE" — is exercised over real TCP without relying on the
 * mock API server's websocket fidelity (same seam as
 * {@code PortForwardServiceIT}).
 *
 * <p>Routes live under {@code /api/clusters/**}, so POST/DELETE are
 * mutation-gated by {@code MutationPolicyInterceptor}: a read-only context
 * is denied with {@code 403 mutation_denied} before the controller runs.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class PortForwardsIT {

  private static final JsonMapper DESCRIPTOR_MAPPER = new JsonMapper();

  private static KubernetesMockServer cluster;
  private static KubernetesClient adminClient;

  /** Loopback listeners the fake opener bound — closed in tearDown as a leak net. */
  private static final List<LoopbackForward> echoes = new CopyOnWriteArrayList<>();

  private static final PortForwardOpener ECHO_OPENER =
      (pod, remotePort, bindAddress, localPort) -> {
        LoopbackForward forward = new LoopbackForward(bindAddress, localPort);
        echoes.add(forward);
        return forward;
      };

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    adminClient = cluster.createClient();
  }

  @AfterAll
  static void stopCluster() {
    adminClient.close();
    shutdownQuietly(cluster);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of("ctx", cluster.url("/"), "ro", cluster.url("/")));
    }

    /**
     * The real service, but with the opener seam bound to a loopback-socket
     * fake — POST answers a descriptor for a listener a {@link Socket} can
     * actually connect to, and DELETE really closes it.
     */
    @Bean
    @Primary
    PortForwardService echoPortForwardService(
        ClusterConnectionManager connections,
        ConnectionOwnerResolver owners,
        ServiceTargetResolver resolver) {
      return new PortForwardService(connections, owners, resolver, ECHO_OPENER);
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : List.of("ctx", "ro")) {
      try {
        connections.disconnect(ctx);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
    echoes.forEach(LoopbackForward::close); // safety net for leaked listeners
    echoes.clear();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<TunnelDescriptor> create(String context, Map<String, ?> body) {
    ResponseEntity<JsonNode> raw =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/portforwards"),
            HttpMethod.POST,
            new HttpEntity<>(body),
            JsonNode.class);
    return descriptorResponse(raw);
  }

  /** Error bodies are not descriptor-shaped — only convert on success. */
  private static ResponseEntity<TunnelDescriptor> descriptorResponse(
      ResponseEntity<JsonNode> raw) {
    TunnelDescriptor body =
        raw.getStatusCode().is2xxSuccessful() && raw.getBody() != null
            ? DESCRIPTOR_MAPPER.treeToValue(raw.getBody(), TunnelDescriptor.class)
            : null;
    return ResponseEntity.status(raw.getStatusCode())
        .headers(raw.getHeaders())
        .body(body);
  }

  private ResponseEntity<List<TunnelDescriptor>> list(String context) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/portforwards"),
        HttpMethod.GET,
        null,
        new ParameterizedTypeReference<>() {});
  }

  private ResponseEntity<Map<String, Object>> terminate(String context, String id) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/portforwards/" + id),
        HttpMethod.DELETE,
        null,
        new ParameterizedTypeReference<>() {});
  }

  private void createPod(String ns, String name, Map<String, String> labels) {
    adminClient
        .pods()
        .inNamespace(ns)
        .resource(
            new io.fabric8.kubernetes.api.model.PodBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .withLabels(labels)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .addNewPort()
                .withName("http")
                .withContainerPort(9090)
                .endPort()
                .endContainer()
                .endSpec()
                .build())
        .create();
  }

  private void createService(
      String ns, String name, Map<String, String> selector, int svcPort, IntOrString targetPort) {
    adminClient
        .services()
        .inNamespace(ns)
        .resource(
            new io.fabric8.kubernetes.api.model.ServiceBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .endMetadata()
                .withNewSpec()
                .withSelector(selector)
                .addNewPort()
                .withPort(svcPort)
                .withTargetPort(targetPort)
                .endPort()
                .endSpec()
                .build())
        .create();
  }

  /** Marks {@code pods} ready under {@code svc} on the EndpointSlice watch leg. */
  private void putSlice(String ns, String slice, String svc, List<String> pods) {
    EndpointSliceBuilder builder =
        new EndpointSliceBuilder()
            .withNewMetadata()
            .withName(slice)
            .withNamespace(ns)
            .withLabels(Map.of("kubernetes.io/service-name", svc))
            .endMetadata()
            .withAddressType("IPv4");
    int i = 0;
    for (String pod : pods) {
      builder
          .addNewEndpoint()
          .withAddresses("10.0.0." + (10 + i++))
          .withNewConditions()
          .withReady(true)
          .endConditions()
          .withNewTargetRef()
          .withKind("Pod")
          .withName(pod)
          .withNamespace(ns)
          .endTargetRef()
          .endEndpoint();
    }
    builder.addNewPort().withName("http").withPort(9090).endPort();
    adminClient
        .discovery()
        .v1()
        .endpointSlices()
        .inNamespace(ns)
        .resource(builder.build())
        .createOr(NonDeletingOperation::patch);
  }

  /** Same on the Endpoints fallback leg — the mock's /apis picks which watch attaches. */
  private void putEndpoints(String ns, String svc, List<String> pods) {
    EndpointsBuilder builder =
        new EndpointsBuilder()
            .withNewMetadata()
            .withName(svc)
            .withNamespace(ns)
            .endMetadata();
    var subset = builder.addNewSubset();
    int i = 0;
    for (String pod : pods) {
      subset
          .addNewAddress()
          .withIp("10.0.0." + (10 + i++))
          .withNewTargetRef()
          .withKind("Pod")
          .withName(pod)
          .withNamespace(ns)
          .endTargetRef()
          .endAddress();
    }
    subset.addNewPort().withPort(9090).endPort().endSubset();
    adminClient.endpoints().inNamespace(ns).resource(builder.build())
        .createOr(NonDeletingOperation::patch);
  }

  /**
   * The forward binds its loopback listener on a worker thread and a closed
   * listener keeps accepting queued SYNs briefly — both directions race a
   * one-shot connect. Poll instead.
   */
  private static void assertListenerOpen(int localPort) {
    await(
        "listener on loopback:" + localPort + " accepts",
        Duration.ofSeconds(10),
        () -> canConnect(localPort));
  }

  private static void assertListenerClosed(int localPort) {
    await(
        "listener on loopback:" + localPort + " is closed",
        Duration.ofSeconds(10),
        () -> !canConnect(localPort));
  }

  private static boolean canConnect(int localPort) {
    try {
      new Socket(InetAddress.getLoopbackAddress(), localPort).close();
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  // ------------------------------------------------------------- REQ-101.3

  @Test
  void post_then_get_then_delete_lifecycle() throws Exception {
    createPod("pf", "p", Map.of("app", "web"));

    // POST → descriptor for a live loopback listener; localPort=0 reports
    // the ephemeral pick.
    ResponseEntity<TunnelDescriptor> created =
        create(
            "ctx",
            Map.of(
                "kind", "pods",
                "namespace", "pf",
                "name", "p",
                "localPort", 0,
                "remotePort", 8080));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    TunnelDescriptor tunnel = created.getBody();
    assertThat(tunnel).isNotNull();
    assertThat(tunnel.id()).isNotBlank();
    assertThat(tunnel.context()).isEqualTo("ctx");
    assertThat(tunnel.targetKind()).isEqualTo("pods");
    assertThat(tunnel.namespace()).isEqualTo("pf");
    assertThat(tunnel.name()).isEqualTo("p");
    assertThat(tunnel.remotePort()).isEqualTo(8080);
    assertThat(tunnel.localPort()).isGreaterThan(0);
    assertThat(tunnel.state()).isEqualTo(TunnelDescriptor.State.OPEN);
    assertThat(tunnel.createdAt()).isNotNull();
    assertThat(tunnel.backingPod()).isEqualTo("p");

    // The descriptor's listener really accepts TCP on loopback.
    assertListenerOpen(tunnel.localPort());

    // GET lists the live tunnel for this (owner, context).
    ResponseEntity<List<TunnelDescriptor>> listed = list("ctx");
    assertThat(listed.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(listed.getBody()).extracting(TunnelDescriptor::id).containsExactly(tunnel.id());

    // DELETE removes the descriptor AND closes the listener.
    assertThat(terminate("ctx", tunnel.id()).getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(list("ctx").getBody()).isEmpty();
    assertListenerClosed(tunnel.localPort());
  }

  @Test
  void post_service_target_reports_resolved_container_port() throws Exception {
    Map<String, String> selector = Map.of("app", "web");
    createService("pf", "web-svc", selector, 80, new IntOrString("http"));
    createPod("pf", "web-0", selector); // container port http -> 9090
    // The mock runs no endpoint controller — publish what a real cluster's
    // would so the seeded retarget evaluation sees web-0 ready instead of
    // recording "no-ready-pods" whenever its async run wins the race.
    putSlice("pf", "web-svc-abc", "web-svc", List.of("web-0"));
    putEndpoints("pf", "web-svc", List.of("web-0"));

    // The documented contract: the descriptor's remotePort is the resolved
    // containerPort (kubectl port-forward svc/… semantics), not the
    // service port the caller sent.
    ResponseEntity<TunnelDescriptor> created =
        create(
            "ctx",
            Map.of(
                "kind", "services",
                "namespace", "pf",
                "name", "web-svc",
                "remotePort", 80));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    TunnelDescriptor tunnel = created.getBody();
    assertThat(tunnel.targetKind()).isEqualTo("services");
    assertThat(tunnel.name()).isEqualTo("web-svc");
    assertThat(tunnel.remotePort()).isEqualTo(9090);
    // REQ-207.2 — the wire descriptor carries the self-healing fields.
    assertThat(tunnel.backingPod()).isEqualTo("web-0");
    assertThat(tunnel.retargets()).isEmpty();
    assertListenerOpen(tunnel.localPort());
  }

  @Test
  void delete_unknown_tunnel_is_404() {
    assertThat(terminate("ctx", "no-such-tunnel").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void post_on_readonly_context_is_mutation_denied() {
    // The {ctx} route convention puts POST under MutationPolicyInterceptor:
    // read-only is denied before the controller runs — the endpoint never
    // opens a listener.
    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/clusters/ro/portforwards"),
            HttpMethod.POST,
            new HttpEntity<>(
                Map.of(
                    "kind", "pods",
                    "namespace", "pf",
                    "name", "p",
                    "remotePort", 8080)),
            new ParameterizedTypeReference<>() {});
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "read_only")
        .containsEntry("context", "ro");
    assertThat(echoes).as("no listener was bound for a denied create").isEmpty();
  }

  @Test
  void post_unresolvable_target_is_404_and_bad_body_400() {
    // Target that cannot be resolved to a pod → 404.
    assertThat(
            create(
                    "ctx",
                    Map.of(
                        "kind", "pods",
                        "namespace", "pf",
                        "name", "ghost",
                        "remotePort", 8080))
                .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // Missing required fields / unknown kind → 400.
    assertThat(create("ctx", Map.of("kind", "pods")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            create(
                    "ctx",
                    Map.of(
                        "kind", "deployments",
                        "namespace", "pf",
                        "name", "p",
                        "remotePort", 8080))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  /**
   * Loopback {@link ServerSocket} standing in for a real Fabric8
   * {@link LocalPortForward}: accepts TCP while open, refuses once closed.
   */
  private static final class LoopbackForward implements LocalPortForward {
    private final ServerSocket server;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private volatile boolean alive = true;

    LoopbackForward(InetAddress bind, int localPort) throws IOException {
      server = new ServerSocket();
      server.bind(new InetSocketAddress(bind, localPort));
      Thread accept = new Thread(this::acceptLoop, "pf-it-accept-" + server.getLocalPort());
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
