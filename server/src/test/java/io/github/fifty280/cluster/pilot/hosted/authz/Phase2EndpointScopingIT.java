package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.helm.HelmBinaryResolver;
import io.github.fifty280.cluster.pilot.helm.HelmFixtures;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-107.3 — hosted-mode per-user scoping across the endpoint families phase
 * 2 added under {@code /api/clusters/{ctx}/}. {@code
 * ClusterAuthorizationInterceptor} denies any request naming a context outside
 * the caller's merged visible set with a flat {@code 404} (invisible ==
 * unknown), and the per-owner session map means a <em>same-named</em> context
 * resolves only the caller's own session. This suite proves both legs on the
 * real routes:
 *
 * <ul>
 *   <li>user B on user A's context ({@code a-ctx}) — every family → 404:
 *       kinds/table/detail, yaml read/diff/apply, actions, diff, helm reads
 *       and all four helm writes, helm ops/availability, metrics, namespaces,
 *       health, plus port-forwards (unmapped under hosted — the required
 *       404/denied answer, see {@code HostedPortForwardAbsentIT});
 *   <li>user A on the same paths — the families answer normally;
 *   <li>same-named {@code ctx} (A→clusterA, B→clusterB) — helm reads, diff,
 *       and helm writes resolve the caller's own cluster/credentials only; a
 *       helm op handle is not readable cross-user;
 *   <li>the WS {@code exec} channel inherits the same scoping (the full
 *       REQ-107.2 leg lives in {@code ExecChannelHostedIT});
 *   <li>the HTTP mutation policy is also live under hosted — a read-only or
 *       protected-locked session on a visible context still 403s.
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
@SuppressWarnings("unchecked") // Map bodies → typed reads
class Phase2EndpointScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;
  private static KubernetesMockServer clusterB;
  private static KubernetesClient clientA;
  private static KubernetesClient clientB;
  private static Path stubHelm;

  /** Where the stub helm records what the subprocess saw. */
  @TempDir static Path stubDir;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    registry.add(
        "clusterpilot.hosted.vault.key",
        () -> Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add("clusterpilot.hosted.authorization-cache-ttl", () -> "500ms");
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:phase2-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() throws IOException {
    clusterA = startMockServer();
    clusterB = startMockServer();
    clientA = clusterA.createClient();
    clientB = clusterB.createClient();
    // Stub `helm`: records the $KUBECONFIG path + content per op (the proof a
    // write ran with the caller's own credential material) and exits cleanly.
    // Markers are keyed on "$1-$2" — verb + release name — so two ops can
    // never share a marker file: tests submit writes under unique release
    // names and a lagging async op from an earlier leg lands on a filename
    // no other test awaits.
    stubHelm = stubDir.resolve("helm-stub.sh");
    Files.writeString(
        stubHelm,
        "#!/bin/sh\n"
            + "printf '%s' \"$KUBECONFIG\" > \"" + stubDir.toString().replace('\\', '/') + "/$1-$2-kubeconfig-path.txt\"\n"
            + "cat \"$KUBECONFIG\" > \"" + stubDir.toString().replace('\\', '/') + "/$1-$2-kubeconfig-content.txt\"\n"
            + "echo \"$1 $2 done\"\nexit 0\n");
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
  static void stopAll() {
    clientA.close();
    clientB.close();
    shutdownQuietly(clusterA);
    shutdownQuietly(clusterB);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  /** Stub resolver: always reports the script — hosted helm writes need no real binary. */
  @TestConfiguration
  static class TestBeans {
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
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;

  /** Disconnects to run after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();
  private final List<WsTestClient> sockets = new ArrayList<>();

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
    // Helm stub markers are per-test evidence — wipe leftovers from earlier tests.
    try (var files = Files.list(stubDir)) {
      for (Path f : files.filter(p -> !p.getFileName().toString().equals("helm-stub.sh")).toList()) {
        Files.deleteIfExists(f);
      }
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }

  @AfterEach
  void tearDown() {
    for (Runnable disconnect : disconnects) {
      disconnect.run();
    }
    disconnects.clear();
    for (WsTestClient socket : sockets) {
      try {
        socket.close();
      } catch (IOException ignored) {
      }
    }
    sockets.clear();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  // ---------------------------------------------------------------- tokens

  private static HttpHeaders userAHeaders() {
    return bearer(USER_A, Map.of("groups", List.of("team-x")));
  }

  private static HttpHeaders userBHeaders() {
    return bearer(USER_B, Map.of("groups", List.of("team-y")));
  }

  private static HttpHeaders bearer(String subject, Map<String, Object> claims) {
    HttpHeaders headers = new HttpHeaders();
    headers.add("Authorization", "Bearer " + oidc.bearerToken(subject, claims));
    return headers;
  }

  private static String token(String subject, Map<String, Object> claims) {
    return oidc.bearerToken(subject, claims);
  }

  // ------------------------------------------------------------- api calls

  private void upload(HttpHeaders headers, String name, String kubeconfigYaml) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add(
        "file",
        new ByteArrayResource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)) {
          @Override
          public String getFilename() {
            return "kubeconfig.yaml";
          }
        });
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
  }

  private void connectAndTrack(HttpHeaders headers, String context) {
    connectAndTrack(headers, context, null);
  }

  private void connectAndTrack(HttpHeaders headers, String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/connect"),
            HttpMethod.POST,
            new HttpEntity<>(body, headers),
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(
        () ->
            restTemplate.exchange(
                api("/api/clusters/" + context + "/disconnect"),
                HttpMethod.POST,
                new HttpEntity<>(headers),
                String.class));
  }

  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        api(path), method, new HttpEntity<>(body, headers), String.class);
  }

  // ------------------------------------------------------------- fixtures

  private static void configMap(
      KubernetesClient client, String namespace, String name, Map<String, String> data) {
    configMap(client, namespace, name, data, null);
  }

  private static void configMap(
      KubernetesClient client,
      String namespace,
      String name,
      Map<String, String> data,
      String lastAppliedJson) {
    var builder =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .endMetadata()
            .withData(data);
    if (lastAppliedJson != null) {
      builder
          .editMetadata()
          .addToAnnotations(
              "kubectl.kubernetes.io/last-applied-configuration", lastAppliedJson)
          .endMetadata();
    }
    client.configMaps().inNamespace(namespace).resource(builder.build()).createOr(NonDeletingOperation::patch);
  }

  private static void releaseSecret(
      KubernetesClient client, String namespace, String releaseName) {
    client
        .secrets()
        .inNamespace(namespace)
        .resource(
            HelmFixtures.releaseSecret(
                namespace,
                releaseName,
                1,
                "deployed",
                Instant.parse("2026-11-10T12:00:00Z"),
                "wordpress",
                "17.0.6",
                "image:\n  tag: 2.0\n",
                "image:\n  tag: 1.0\n",
                "manifest"))
        .createOr(NonDeletingOperation::patch);
  }

  /**
   * {@code BooleanSupplier}-friendly predicate for {@code await}: the file
   * exists <em>and</em> already contains {@code needle}. A missing or
   * half-written file answers {@code false} so the poll keeps waiting
   * instead of reading a torn write.
   */
  private static boolean fileContains(Path file, String needle) {
    try {
      return Files.exists(file) && Files.readString(file).contains(needle);
    } catch (IOException e) {
      return false;
    }
  }

  /** GETs a yaml endpoint and returns the {@code yaml} document field. */
  private String yamlDocument(HttpHeaders headers, String path) {
    ResponseEntity<String> response = request(headers, HttpMethod.GET, path, null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    try {
      return MAPPER.readTree(response.getBody()).get("yaml").asString();
    } catch (Exception e) {
      throw new AssertionError("yaml response carried no document", e);
    }
  }

  // ------------------------------------------------------------- ws helpers

  private WsTestClient ws(String subject, Map<String, Object> claims) {
    WsTestClient client = WsTestClient.connect(port, token(subject, claims));
    sockets.add(client);
    return client;
  }

  private static String subscribeExec(String context) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", "exec");
    node.put("context", context);
    node.put("namespace", "ns");
    node.putObject("params").put("pod", "p1");
    return node.toString();
  }

  // ---- the probe matrix -------------------------------------------------------

  /** One request against a cluster-scoped route; {@code family} names the endpoint family. */
  private record Probe(String family, HttpMethod method, String path, Map<String, Object> body) {
    @Override
    public String toString() {
      return method + " " + path + " (" + family + ")";
    }
  }

  private static Probe probe(
      String family, HttpMethod method, String path, Map<String, Object> body) {
    return new Probe(family, method, path, body);
  }

  /**
   * Every phase-2 endpoint family under {@code /api/clusters/{ctx}/}, plus the
   * phase-1 mutation surface (yaml verbs, actions) and reads the families
   * accompany. Port-forwards is included even though its mappings are absent
   * under hosted: the required outcome is 404/denied either way.
   */
  private static List<Probe> allFamilies(String ctx) {
    String c = "/api/clusters/" + ctx;
    Map<String, Object> helmBody =
        Map.of("name", "wp", "namespace", "apps", "chart", "bitnami/wordpress");
    return List.of(
        probe("kinds", HttpMethod.GET, c + "/kinds", null),
        probe("kind table", HttpMethod.GET, c + "/kinds/configmaps/table", null),
        probe("resource detail", HttpMethod.GET, c + "/kinds/configmaps/ns/cm1/detail", null),
        probe("yaml read", HttpMethod.GET, c + "/kinds/configmaps/cm1/yaml?namespace=ns", null),
        probe(
            "yaml diff preview",
            HttpMethod.POST,
            c + "/kinds/configmaps/cm1/yaml/diff?namespace=ns",
            Map.of("yaml", "apiVersion: v1\nkind: ConfigMap\ndata:\n  k: v\n")),
        probe(
            "yaml apply",
            HttpMethod.PATCH,
            c + "/kinds/configmaps/cm1/yaml?namespace=ns",
            Map.of("patch", Map.of("data", Map.of("k", "patched")))),
        probe(
            "action delete",
            HttpMethod.POST,
            c + "/kinds/configmaps/ns/cm1/delete",
            Map.of()),
        probe(
            "resource diff",
            HttpMethod.GET,
            c + "/diff?kind=configmaps&namespace=ns&name=cm1&target=last-applied",
            null),
        probe("helm releases", HttpMethod.GET, c + "/helm/releases", null),
        probe("helm release detail", HttpMethod.GET, c + "/helm/releases/apps/wp", null),
        probe("helm install", HttpMethod.POST, c + "/helm/install", helmBody),
        probe("helm upgrade", HttpMethod.POST, c + "/helm/upgrade", helmBody),
        probe(
            "helm rollback",
            HttpMethod.POST,
            c + "/helm/rollback",
            Map.of("name", "wp", "namespace", "apps", "revision", 1)),
        probe(
            "helm uninstall",
            HttpMethod.POST,
            c + "/helm/uninstall",
            Map.of("name", "wp", "namespace", "apps")),
        probe("helm op status", HttpMethod.GET, c + "/helm/ops/op-x", null),
        probe("helm availability", HttpMethod.GET, c + "/helm/availability", null),
        probe("portforward list", HttpMethod.GET, c + "/portforwards", null),
        probe(
            "portforward create",
            HttpMethod.POST,
            c + "/portforwards",
            Map.of("kind", "pods", "namespace", "ns", "name", "p", "remotePort", 8080)),
        probe("portforward terminate", HttpMethod.DELETE, c + "/portforwards/t1", null),
        probe("pod metrics", HttpMethod.GET, c + "/metrics/pods", null),
        probe("namespace overview", HttpMethod.GET, c + "/namespaces/overview", null),
        probe("cluster health", HttpMethod.GET, c + "/health", null));
  }

  // ------------------------------------------------------------ REQ-107.3

  @Test
  void invisible_context_denies_every_endpoint_family() {
    // A's context exists and has a live session — B still cannot name it.
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");

    for (Probe probe : allFamilies("a-ctx")) {
      assertThat(request(userBHeaders(), probe.method(), probe.path(), probe.body())
              .getStatusCode())
          .as("%s must be denied for a caller without the context", probe)
          .isEqualTo(HttpStatus.NOT_FOUND);
    }
  }

  @Test
  void owner_reaches_every_family_on_own_context() {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");

    String applied =
        "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"cm1\","
            + "\"namespace\":\"ns\"},\"data\":{\"k\":\"1\"}}";
    configMap(clientA, "ns", "cm1", Map.of("k", "2"), applied);
    releaseSecret(clientA, "apps", "wp");

    HttpHeaders a = userAHeaders();

    // Read families answer with real content.
    assertThat(request(a, HttpMethod.GET, "/api/clusters/a-ctx/kinds", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/kinds/configmaps/cm1/yaml?namespace=ns",
                    null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);
    await(
        "cm1 to appear in the table",
        Duration.ofSeconds(10),
        () ->
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/kinds/configmaps/table", null)
                    .getStatusCode()
                == HttpStatus.OK);
    assertThat(
            request(
                    a,
                    HttpMethod.GET,
                    "/api/clusters/a-ctx/diff?kind=configmaps&namespace=ns&name=cm1"
                        + "&target=last-applied",
                    null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);

    // Helm reads.
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/helm/releases", null).getBody())
        .contains("wp");
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/helm/releases/apps/wp", null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/helm/availability", null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);

    // A helm write is admitted and its op handle is pollable by the owner.
    // The release name is unique to this leg — its async op may outlive the
    // test, and a unique marker name keeps a late stub write from colliding
    // with a sibling test's marker.
    ResponseEntity<String> install =
        request(
            a,
            HttpMethod.POST,
            "/api/clusters/a-ctx/helm/install",
            Map.of(
                "name", "wp-owner-leg", "namespace", "apps", "chart", "bitnami/wordpress"));
    assertThat(install.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    String opId;
    try {
      opId = MAPPER.readTree(install.getBody()).get("opId").asString();
    } catch (Exception e) {
      throw new AssertionError("install response carried no opId", e);
    }
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/helm/ops/" + opId, null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);

    // Port-forward routes are absent under hosted even for the context owner —
    // unmapped, not merely denied (REQ-101.4).
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/a-ctx/portforwards", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(
            request(
                    a,
                    HttpMethod.POST,
                    "/api/clusters/a-ctx/portforwards",
                    Map.of("kind", "pods", "namespace", "ns", "name", "p", "remotePort", 8080))
                .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void same_named_contexts_resolve_the_callers_own_session_and_credentials() {
    // Both users name their context "ctx" but each points at a different
    // cluster — the cross-principal collision of REQ-014.6 applied to the
    // phase-2 families.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    connectAndTrack(userAHeaders(), "ctx");
    connectAndTrack(userBHeaders(), "ctx");

    releaseSecret(clientA, "apps", "rel-a");
    releaseSecret(clientB, "apps", "rel-b");
    configMap(clientA, "ns", "marker", Map.of("owner", "a"));
    configMap(clientB, "ns", "marker", Map.of("owner", "b"));

    HttpHeaders a = userAHeaders();
    HttpHeaders b = userBHeaders();

    // Helm release lists come from each caller's own cluster.
    String aReleases = request(a, HttpMethod.GET, "/api/clusters/ctx/helm/releases", null).getBody();
    assertThat(aReleases).contains("rel-a").doesNotContain("rel-b");
    String bReleases = request(b, HttpMethod.GET, "/api/clusters/ctx/helm/releases", null).getBody();
    assertThat(bReleases).contains("rel-b").doesNotContain("rel-a");

    // yaml reads resolve each caller's own session.
    String aYaml = yamlDocument(a, "/api/clusters/ctx/kinds/configmaps/marker/yaml?namespace=ns");
    assertThat(aYaml).contains("owner: \"a\"").doesNotContain("owner: \"b\"");
    String bYaml = yamlDocument(b, "/api/clusters/ctx/kinds/configmaps/marker/yaml?namespace=ns");
    assertThat(bYaml).contains("owner: \"b\"").doesNotContain("owner: \"a\"");

    // REGRESSION: a lagging async op from an earlier leg can still land its
    // stub marker after @BeforeEach wiped the shared stubDir. Seed the old
    // shared marker name with foreign (A's) material to simulate that stale
    // write — the assertions below must only ever see THIS op's marker.
    try {
      Files.writeString(
          stubDir.resolve("install-kubeconfig-content.txt"),
          kubeconfigYaml("ctx", clusterA.url("/")));
    } catch (IOException e) {
      throw new AssertionError(e);
    }

    // A helm write by B runs with B's kubeconfig — never A's — and its op
    // handle is invisible to A even under the same-named context path. The
    // release name is unique to this leg so the stub marker can only ever be
    // written by THIS op (see the seeded stale-marker regression above).
    ResponseEntity<String> install =
        request(
            b,
            HttpMethod.POST,
            "/api/clusters/ctx/helm/install",
            Map.of(
                "name", "wp-b-same-ctx", "namespace", "apps", "chart", "bitnami/wordpress"));
    assertThat(install.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    String opId;
    try {
      opId = MAPPER.readTree(install.getBody()).get("opId").asString();
    } catch (Exception e) {
      throw new AssertionError("install response carried no opId", e);
    }

    // Await the recorded CONTENT, not bare existence — `cat` writes the
    // marker non-atomically, so exists-then-read could observe a torn write.
    Path marker = stubDir.resolve("install-wp-b-same-ctx-kubeconfig-content.txt");
    await(
        "B's install kubeconfig to be recorded",
        Duration.ofSeconds(10),
        () -> fileContains(marker, clusterB.url("/")));
    try {
      String material = Files.readString(marker);
      assertThat(material)
          .as("B's helm write must carry B's vault kubeconfig (cluster B)")
          .contains(clusterB.url("/"))
          .doesNotContain(clusterA.url("/"));
      // The runner's temp kubeconfig is deleted when the op exits. The stub
      // writes the path marker before the content marker, so it is already
      // complete once the content predicate passed.
      String path =
          Files.readString(stubDir.resolve("install-wp-b-same-ctx-kubeconfig-path.txt"));
      await(
          "temp kubeconfig deleted",
          Duration.ofSeconds(10),
          () -> !Files.exists(Path.of(path)));
    } catch (IOException e) {
      throw new AssertionError(e);
    }

    // A cannot read B's op, even by id, through A's own same-named context.
    assertThat(
            request(a, HttpMethod.GET, "/api/clusters/ctx/helm/ops/" + opId, null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    // B can poll its own op.
    assertThat(
            request(b, HttpMethod.GET, "/api/clusters/ctx/helm/ops/" + opId, null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  @Test
  void hosted_mutation_policy_is_enforced_on_top_of_visibility() {
    // The HTTP mutation policy is profile-independent: a session declaring
    // READ_ONLY or PROTECTED-and-locked denies mutating verbs even under
    // hosted, on a context the caller owns.
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    HttpHeaders a = userAHeaders();

    // Unique release name — the granted install below runs async and may
    // outlive this test; its stub marker must not collide with a sibling's.
    connectAndTrack(a, "a-ctx", "READ_ONLY");
    ResponseEntity<String> denied =
        request(
            a,
            HttpMethod.POST,
            "/api/clusters/a-ctx/helm/install",
            Map.of(
                "name", "wp-policy-leg", "namespace", "apps", "chart", "bitnami/wordpress"));
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("read_only");

    // PROTECTED-locked denies without a grant; an unlock grant admits.
    connectAndTrack(a, "a-ctx", "PROTECTED");
    assertThat(
            request(
                    a,
                    HttpMethod.POST,
                    "/api/clusters/a-ctx/helm/install",
                    Map.of(
                        "name",
                        "wp-policy-leg",
                        "namespace",
                        "apps",
                        "chart",
                        "bitnami/wordpress"))
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    ResponseEntity<String> unlock =
        request(a, HttpMethod.POST, "/api/clusters/a-ctx/unlock", null);
    assertThat(unlock.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant;
    try {
      grant = MAPPER.readTree(unlock.getBody()).get("grant").asString();
    } catch (Exception e) {
      throw new AssertionError("unlock response carried no grant", e);
    }
    HttpHeaders granted = new HttpHeaders();
    granted.putAll(a);
    granted.set("X-Unlock-Grant", grant);
    assertThat(
            request(
                    granted,
                    HttpMethod.POST,
                    "/api/clusters/a-ctx/helm/install",
                    Map.of(
                        "name",
                        "wp-policy-leg",
                        "namespace",
                        "apps",
                        "chart",
                        "bitnami/wordpress"))
                .getStatusCode())
        .isEqualTo(HttpStatus.ACCEPTED);
  }

  @Test
  void exec_subscribe_is_scoped_to_the_calling_principal() {
    upload(userAHeaders(), "a-config", kubeconfigYaml("a-ctx", clusterA.url("/")));
    upload(userBHeaders(), "b-config", kubeconfigYaml("ctx", clusterB.url("/")));
    connectAndTrack(userAHeaders(), "a-ctx");
    connectAndTrack(userBHeaders(), "ctx");

    WsTestClient wsB = ws(USER_B, Map.of("groups", List.of("team-y")));

    // A's context is invisible to B — the exec subscribe is denied.
    try {
      wsB.send(subscribeExec("a-ctx"));
      assertThat(wsB.nextFrame("exec denial").path("type").asString()).isEqualTo("error");
    } catch (IOException e) {
      throw new AssertionError(e);
    }

    // B's own context admits: the authorizer passes it and the exec channel
    // policy resolves B's own (owner, context) session — never A's.
    try {
      wsB.send(subscribeExec("ctx"));
      JsonNode ack = wsB.nextFrame("exec subscribed");
      assertThat(ack.path("type").asString()).isEqualTo("subscribed");
      assertThat(ack.path("channel").asString()).isEqualTo("exec");
    } catch (IOException e) {
      throw new AssertionError(e);
    }
  }
}
