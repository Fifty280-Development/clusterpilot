package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.pf.PortForwardOpener;
import io.github.fifty280.cluster.pilot.pf.PortForwardService;
import io.github.fifty280.cluster.pilot.pf.ServiceTargetResolver;
import io.github.fifty280.cluster.pilot.pf.dto.TunnelDescriptor;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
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
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * REQ-206.2/.3 — saved port-forward REST surface:
 * {@code GET|POST /api/portforwards/saved},
 * {@code GET|DELETE /api/portforwards/saved/{name}} and
 * {@code POST /api/portforwards/saved/{name}/launch}.
 *
 * <p>CRUD is per-owner app state — no mutation gate. Launch is a tunnel
 * create: it must produce a {@link TunnelDescriptor} identical to
 * {@code POST /api/clusters/{ctx}/portforwards} (the real
 * {@link PortForwardService} bean is swapped for one whose
 * {@link PortForwardOpener} binds real loopback sockets — the same seam as
 * {@code PortForwardsIT}).
 *
 * <p><b>Policy.</b> {@code /api/portforwards/**} sits outside
 * {@code /api/clusters/**}, so {@code MutationPolicyInterceptor} never fires
 * on these routes. Launch must apply the same verdict explicitly:
 * read-only → {@code 403 mutation_denied}, protected-locked → {@code 403}
 * without a grant / {@code 201} with a live {@code X-Unlock-Grant}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class SavedPortForwardsIT {

  private static final String GRANT_HEADER = "X-Unlock-Grant";
  private static final JsonMapper DESCRIPTOR_MAPPER = new JsonMapper();

  private static KubernetesMockServer cluster;
  private static KubernetesClient adminClient;
  private static Path storeFile;

  /** Loopback listeners the fake opener bound — closed in tearDown as a leak net. */
  private static final List<LoopbackForward> echoes = new CopyOnWriteArrayList<>();

  private static final PortForwardOpener ECHO_OPENER =
      (pod, remotePort, bindAddress, localPort) -> {
        LoopbackForward forward = new LoopbackForward(bindAddress, localPort);
        echoes.add(forward);
        return forward;
      };

  @DynamicPropertySource
  static void storePath(DynamicPropertyRegistry registry) throws IOException {
    // Keep the file store out of the developer's real ~/.clusterpilot.
    storeFile = Files.createTempDirectory("saved-pf-it").resolve("portforwards.json");
    registry.add("clusterpilot.portforwards-path", () -> storeFile.toString());
  }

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
      return sourceOf(
          Map.of(
              "ctx", cluster.url("/"),
              "ro", cluster.url("/"),
              "locked", cluster.url("/")));
    }

    /** The real service, opener seam bound to loopback sockets (PortForwardsIT precedent). */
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
  void connectAll() throws IOException {
    Files.deleteIfExists(storeFile);
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : List.of("ctx", "ro", "locked")) {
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

  private ResponseEntity<JsonNode> save(Map<String, ?> body) {
    return restTemplate.exchange(
        api("/api/portforwards/saved"),
        HttpMethod.POST,
        new HttpEntity<>(body),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> listSaved() {
    return restTemplate.exchange(
        api("/api/portforwards/saved"), HttpMethod.GET, null, JsonNode.class);
  }

  private ResponseEntity<JsonNode> getSaved(String name) {
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name), HttpMethod.GET, null, JsonNode.class);
  }

  private ResponseEntity<JsonNode> deleteSaved(String name) {
    return restTemplate.exchange(
        api("/api/portforwards/saved/" + name), HttpMethod.DELETE, null, JsonNode.class);
  }

  private ResponseEntity<TunnelDescriptor> launch(String name, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    ResponseEntity<JsonNode> raw =
        restTemplate.exchange(
            api("/api/portforwards/saved/" + name + "/launch"),
            HttpMethod.POST,
            new HttpEntity<>(headers),
            JsonNode.class);
    TunnelDescriptor body =
        raw.getStatusCode().is2xxSuccessful() && raw.getBody() != null
            ? DESCRIPTOR_MAPPER.treeToValue(raw.getBody(), TunnelDescriptor.class)
            : null;
    return ResponseEntity.status(raw.getStatusCode())
        .headers(raw.getHeaders())
        .body(body);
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

  private static Map<String, Object> configBody(
      String name, String context, String kind, String target) {
    return configBody(name, context, kind, target, 8080);
  }

  private static Map<String, Object> configBody(
      String name, String context, String kind, String target, int remotePort) {
    return Map.of(
        "name", name,
        "context", context,
        "kind", kind,
        "namespace", "pf",
        "target", target,
        "remotePort", remotePort);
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
        .createOr(NonDeletingOperation::patch); // fixtures are shared across tests on one mock server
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
        .createOr(NonDeletingOperation::patch);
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
                .endSpec()
                .build())
        .createOr(NonDeletingOperation::patch);
  }

  private static void assertListenerOpen(int localPort) throws IOException {
    try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), localPort)) {
      assertThat(socket.isConnected()).isTrue();
    }
  }

  private static void assertListenerClosed(int localPort) {
    assertThatThrownBy(() -> new Socket(InetAddress.getLoopbackAddress(), localPort).close())
        .as("listener on loopback:%d is closed", localPort)
        .isInstanceOf(ConnectException.class);
  }

  // ------------------------------------------------------------- REQ-206.2

  @Test
  void post_then_list_then_get_then_delete() {
    ResponseEntity<JsonNode> created = save(configBody("web", "ctx", "service", "web-svc"));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    JsonNode config = created.getBody();
    assertThat(config).isNotNull();
    assertThat(config.get("name").asString()).isEqualTo("web");
    assertThat(config.get("context").asString()).isEqualTo("ctx");
    assertThat(config.get("kind").asString()).isEqualTo("service");
    assertThat(config.get("namespace").asString()).isEqualTo("pf");
    assertThat(config.get("target").asString()).isEqualTo("web-svc");
    assertThat(config.get("remotePort").asInt()).isEqualTo(8080);
    assertThat(config.has("localPort")).as("no localPort → ephemeral field omitted").isFalse();

    ResponseEntity<JsonNode> listed = listSaved();
    assertThat(listed.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(listed.getBody()).hasSize(1);
    assertThat(listed.getBody().get(0).get("name").asString()).isEqualTo("web");

    assertThat(getSaved("web").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(getSaved("web").getBody()).isEqualTo(config);

    assertThat(deleteSaved("web").getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(getSaved("web").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(listSaved().getBody()).isEmpty();
  }

  @Test
  void invalid_configs_are_400() {
    // Unknown kind.
    assertThat(save(configBody("bad", "ctx", "deployments", "web")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);

    // remotePort out of range / absent.
    Map<String, Object> portZero =
        new java.util.HashMap<>(configBody("bad2", "ctx", "pod", "p"));
    portZero.put("remotePort", 0);
    assertThat(save(portZero).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    portZero.put("remotePort", 70000);
    assertThat(save(portZero).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    portZero.remove("remotePort");
    assertThat(save(portZero).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

    // localPort out of range when present (null/0 = ephemeral).
    Map<String, Object> badLocal =
        new java.util.HashMap<>(configBody("bad3", "ctx", "pod", "p"));
    badLocal.put("localPort", 70000);
    assertThat(save(badLocal).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    badLocal.put("localPort", -1);
    assertThat(save(badLocal).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

    // Blank target / namespace / context / name.
    for (String field : List.of("target", "namespace", "context", "name")) {
      Map<String, Object> body = new java.util.HashMap<>(configBody("x", "ctx", "pod", "p"));
      body.put(field, " ");
      assertThat(save(body).getStatusCode())
          .as("blank %s must be rejected", field)
          .isEqualTo(HttpStatus.BAD_REQUEST);
    }
  }

  @Test
  void url_hostile_names_are_400_and_nothing_is_persisted() {
    // `name` doubles as the /{name} path segment. Values that can never be
    // addressed back — a raw "/" spans two segments, Tomcat rejects encoded
    // slashes, "." / ".." normalize away — must be refused at save time, or
    // they persist as records that can never be read, deleted, or launched
    // while squatting on the name (re-POST → 409).
    for (String name :
        List.of("a/b", "a\\b", ".", "..", "... . ..", "%2F", "a%2Fb", "?x", "x#y", " x", "x ")) {
      assertThat(save(configBody(name, "ctx", "pod", "p")).getStatusCode())
          .as("name \"%s\" can never be addressed via /{name} and must be rejected", name)
          .isEqualTo(HttpStatus.BAD_REQUEST);
    }
    assertThat(listSaved().getBody())
        .as("rejected names left nothing persisted")
        .isEmpty();

    // The conservative charset still admits the plausible labels — interior
    // spaces, dots, dashes, underscores all survive /{name} addressing.
    assertThat(save(configBody("my config.prod-01_x", "ctx", "pod", "p")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    // java.net.URI skips the client's URI-template handling, which would
    // otherwise double-encode the literal %20 into %2520.
    assertThat(
            restTemplate
                .exchange(
                    java.net.URI.create(api("/api/portforwards/saved/my%20config.prod-01_x")),
                    HttpMethod.DELETE,
                    null,
                    JsonNode.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(listSaved().getBody()).isEmpty();
  }

  @Test
  void duplicate_name_is_409_unknown_name_404() {
    save(configBody("web", "ctx", "pod", "p"));
    assertThat(save(configBody("web", "ctx", "pod", "other")).getStatusCode())
        .isEqualTo(HttpStatus.CONFLICT);

    assertThat(getSaved("ghost").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(deleteSaved("ghost").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(launch("ghost", null).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  // ------------------------------------------------------------- REQ-206.3

  @Test
  void launch_pod_config_creates_tunnel_matching_direct_create() throws Exception {
    createPod("pf", "p", Map.of("app", "web"));
    save(configBody("p-pod", "ctx", "pod", "p"));

    ResponseEntity<TunnelDescriptor> launched = launch("p-pod", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    TunnelDescriptor tunnel = launched.getBody();
    assertThat(tunnel).isNotNull();
    // Identical shape to POST /api/clusters/ctx/portforwards {kind:"pods"}.
    assertThat(tunnel.context()).isEqualTo("ctx");
    assertThat(tunnel.targetKind()).isEqualTo("pods");
    assertThat(tunnel.namespace()).isEqualTo("pf");
    assertThat(tunnel.name()).isEqualTo("p");
    assertThat(tunnel.remotePort()).isEqualTo(8080);
    assertThat(tunnel.localPort()).isGreaterThan(0); // no localPort → ephemeral
    assertThat(tunnel.state()).isEqualTo(TunnelDescriptor.State.OPEN);
    assertThat(tunnel.backingPod()).isEqualTo("p");
    assertListenerOpen(tunnel.localPort());

    // The tunnel is a real one: it lists under the normal pf collection.
    ResponseEntity<List<TunnelDescriptor>> listed =
        restTemplate.exchange(
            api("/api/clusters/ctx/portforwards"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(listed.getBody()).extracting(TunnelDescriptor::id).contains(tunnel.id());
  }

  @Test
  void launch_service_config_resolves_container_port() throws Exception {
    Map<String, String> selector = Map.of("app", "web");
    createService("pf", "web-svc", selector, 80, new IntOrString("http"));
    createPod("pf", "web-0", selector);
    save(configBody("svc", "ctx", "service", "web-svc", 80));

    ResponseEntity<TunnelDescriptor> launched = launch("svc", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    TunnelDescriptor tunnel = launched.getBody();
    assertThat(tunnel.targetKind()).isEqualTo("services");
    assertThat(tunnel.name()).isEqualTo("web-svc");
    assertThat(tunnel.remotePort()).isEqualTo(9090); // resolved containerPort
    assertThat(tunnel.backingPod()).isEqualTo("web-0");
    assertListenerOpen(tunnel.localPort());
  }

  @Test
  void launch_workload_config_resolves_member_pod() throws Exception {
    Map<String, String> selector = Map.of("app", "web");
    createDeployment("pf", "web", selector);
    createPod("pf", "web-0", selector);
    save(configBody("wl", "ctx", "workload", "web"));

    ResponseEntity<TunnelDescriptor> launched = launch("wl", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    TunnelDescriptor tunnel = launched.getBody();
    assertThat(tunnel.targetKind()).isEqualTo("workloads");
    assertThat(tunnel.name()).isEqualTo("web");
    assertThat(tunnel.remotePort()).isEqualTo(8080);
    assertThat(tunnel.backingPod()).isEqualTo("web-0");
    assertListenerOpen(tunnel.localPort());
  }

  @Test
  void launch_binds_configured_local_port() throws Exception {
    createPod("pf", "p", Map.of("app", "web"));
    int free;
    try (ServerSocket socket = new ServerSocket(0)) {
      free = socket.getLocalPort();
    }
    Map<String, Object> body = new java.util.HashMap<>(configBody("pinned", "ctx", "pod", "p"));
    body.put("localPort", free);
    ResponseEntity<JsonNode> created = save(body);
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    // The pinned port round-trips through POST's echo and GET.
    assertThat(created.getBody().get("localPort").asInt()).isEqualTo(free);
    assertThat(getSaved("pinned").getBody().get("localPort").asInt()).isEqualTo(free);

    ResponseEntity<TunnelDescriptor> launched = launch("pinned", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(launched.getBody().localPort()).isEqualTo(free);
    assertListenerOpen(free);
  }

  @Test
  void explicit_local_port_zero_saves_and_launches_ephemeral() throws Exception {
    // localPort: 0 is the spelled-out form of "pick an ephemeral port" —
    // in-range like the absent case, and it must bind ephemeral at launch.
    createPod("pf", "p", Map.of("app", "web"));
    Map<String, Object> body = new java.util.HashMap<>(configBody("ephem", "ctx", "pod", "p"));
    body.put("localPort", 0);
    assertThat(save(body).getStatusCode()).isEqualTo(HttpStatus.CREATED);

    ResponseEntity<TunnelDescriptor> launched = launch("ephem", null);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(launched.getBody().localPort()).isGreaterThan(0);
    assertListenerOpen(launched.getBody().localPort());
  }

  @Test
  void launch_on_readonly_context_is_mutation_denied() {
    createPod("pf", "p", Map.of("app", "web"));
    save(configBody("ro-pod", "ro", "pod", "p"));

    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/portforwards/saved/ro-pod/launch"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "read_only")
        .containsEntry("context", "ro")
        .containsEntry("protection", "READ_ONLY");
    assertThat(echoes).as("no listener was bound for a denied launch").isEmpty();

    // Not even a presented grant unlocks a read-only connection.
    ResponseEntity<Map<String, Object>> deniedWithGrant =
        restTemplate.exchange(
            api("/api/portforwards/saved/ro-pod/launch"),
            HttpMethod.POST,
            new HttpEntity<>(grantHeaders("any-token")),
            new ParameterizedTypeReference<>() {});
    assertThat(deniedWithGrant.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(echoes).isEmpty();
  }

  @Test
  void launch_on_protected_requires_grant() throws Exception {
    createPod("pf", "p", Map.of("app", "web"));
    save(configBody("locked-pod", "locked", "pod", "p"));

    // Locked with no grant → 403 mutation_denied/locked, no listener bound.
    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/portforwards/saved/locked-pod/launch"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "locked")
        .containsEntry("context", "locked")
        .containsEntry("protection", "PROTECTED");
    assertThat(echoes).isEmpty();

    // A bogus grant does not help.
    assertThat(
            restTemplate
                .exchange(
                    api("/api/portforwards/saved/locked-pod/launch"),
                    HttpMethod.POST,
                    new HttpEntity<>(grantHeaders("bogus")),
                    new ParameterizedTypeReference<>() {})
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    // A live grant for this connection → the same 201 a direct create gives.
    String grant = unlock("locked");
    ResponseEntity<TunnelDescriptor> launched = launch("locked-pod", grant);
    assertThat(launched.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(launched.getBody().context()).isEqualTo("locked");
    assertThat(launched.getBody().state()).isEqualTo(TunnelDescriptor.State.OPEN);
    assertListenerOpen(launched.getBody().localPort());
  }

  @Test
  void launch_on_unconnected_context_is_409() {
    // "ghost" is valid config data but has no managed session — the same
    // conflict a direct create on an unconnected context produces.
    save(configBody("ghost-ctx", "ghost", "pod", "p"));

    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            api("/api/portforwards/saved/ghost-ctx/launch"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(echoes).isEmpty();
  }

  @Test
  void launch_unresolvable_target_is_404() {
    // Config is valid; the named pod does not exist.
    save(configBody("missing", "ctx", "pod", "ghost"));
    assertThat(launch("missing", null).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(echoes).isEmpty();
  }

  @Test
  void launch_after_terminate_is_repeatable() throws Exception {
    createPod("pf", "p", Map.of("app", "web"));
    save(configBody("again", "ctx", "pod", "p"));

    TunnelDescriptor first = launch("again", null).getBody();
    assertListenerOpen(first.localPort());

    // Terminate through the normal collection, then launch again.
    assertThat(
            restTemplate
                .exchange(
                    api("/api/clusters/ctx/portforwards/" + first.id()),
                    HttpMethod.DELETE,
                    null,
                    Void.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
    assertListenerClosed(first.localPort());

    ResponseEntity<TunnelDescriptor> second = launch("again", null);
    assertThat(second.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(second.getBody().id()).isNotEqualTo(first.id());
    assertListenerOpen(second.getBody().localPort());
  }

  private static HttpHeaders grantHeaders(String grant) {
    HttpHeaders headers = new HttpHeaders();
    headers.set(GRANT_HEADER, grant);
    return headers;
  }

  /**
   * Loopback {@link ServerSocket} standing in for a real Fabric8
   * {@link LocalPortForward}: accepts TCP while open, refuses once closed.
   * (Identical to {@code PortForwardsIT.LoopbackForward}.)
   */
  private static final class LoopbackForward implements LocalPortForward {
    private final ServerSocket server;
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private volatile boolean alive = true;

    LoopbackForward(InetAddress bind, int localPort) throws IOException {
      server = new ServerSocket();
      server.bind(new InetSocketAddress(bind, localPort));
      Thread accept = new Thread(this::acceptLoop, "saved-pf-it-accept-" + server.getLocalPort());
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
