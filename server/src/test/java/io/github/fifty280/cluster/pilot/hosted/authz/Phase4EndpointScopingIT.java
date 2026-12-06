package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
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
 * REQ-309 — hosted-mode per-user scoping across the endpoint family phase
 * 4 added, the {@code Phase3EndpointScopingIT} (REQ-210.2) mirror:
 *
 * <ul>
 *   <li>{@code GET /api/kubeconfigs/saved} — the aggregated private/shared
 *       listing (REQ-306). Same-owner leg: A sees her own vault entries
 *       ({@code source=private}) plus the admin-registry entries her
 *       policy admits ({@code source=shared}) — metadata only.
 *   <li>Cross-owner leg: B's listing contains none of A's entries or
 *       contexts — existence is not leaked, not even in context names,
 *       {@code /api/contexts}, or error bodies. B cannot write via any
 *       saved route: {@code SavedKubeconfigsController} is
 *       {@code @Profile("local")}, so POST/DELETE under hosted answer
 *       404/405 like every write the read-only surface never mapped. And B
 *       cannot {@code connect} a context from A's listing — invisible ==
 *       unknown.
 *   <li>Unauthenticated leg — 401 on reads, 403 on writes, the whole
 *       family.
 *   <li>{@code POST /api/clusters/{ctx}/connect} remains the policy-gated
 *       leg under hosted too: a session on a protected context denies
 *       mutations {@code locked} without a grant and admits with a live
 *       unlock grant; read-only denies unconditionally.
 *   <li>A response-body scan of every endpoint asserts no kubeconfig
 *       content — no {@code certificate-authority-data},
 *       {@code client-key-data}, tokens, YAML credential stanzas, or vault
 *       fields ({@code ciphertext}/{@code nonce}).
 * </ul>
 *
 * <p>Fixture principals follow {@code HostedSavedKubeconfigsIT}:
 * {@code admin-1} ({@code roles=[admin]}) registers shared clusters;
 * {@code user-a} ({@code groups=[team-x]}) and {@code user-b}
 * ({@code groups=[team-y]}) hold vault entries and subject/group-shared
 * admissions. Fixture kubeconfigs embed {@code MARKER-…} credential
 * material so every response body can be scanned for leaks.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class Phase4EndpointScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String ADMIN = "admin-1";
  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer clusterA;
  private static KubernetesClient clientA;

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
        () -> "jdbc:h2:mem:phase4-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    clusterA = startMockServer();
    clientA = clusterA.createClient();
  }

  @AfterAll
  static void stopAll() {
    clientA.close();
    shutdownQuietly(clusterA);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;

  /** Disconnects to run after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();

  @BeforeEach
  void clean() {
    // Join tables first — they FK into admin_clusters.
    jdbc.update("DELETE FROM admin_cluster_subjects");
    jdbc.update("DELETE FROM admin_cluster_groups");
    jdbc.update("DELETE FROM admin_clusters");
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
  }

  @AfterEach
  void tearDown() {
    for (Runnable disconnect : disconnects) {
      disconnect.run();
    }
    disconnects.clear();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  // ---------------------------------------------------------------- tokens

  private static HttpHeaders adminHeaders() {
    return bearer(ADMIN, Map.of("roles", List.of("admin")));
  }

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

  // ------------------------------------------------------------- fixtures

  /**
   * A parseable kubeconfig declaring one context per name, all pointing at
   * {@code serverUrl}, with {@code marker} embedded in the user token —
   * and, for {@code fullCredentials} fixtures, in the
   * {@code certificate-authority-data}/{@code client-key-data}/
   * {@code client-certificate-data} stanzas — so response bodies can be
   * scanned for leaks. Connectable fixtures pass {@code false} so the
   * client build never decodes marker certificates.
   */
  private static String kubeconfig(
      String marker, String serverUrl, boolean fullCredentials, String... contexts) {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(serverUrl).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
      if (fullCredentials) {
        doc.append("    certificate-authority-data: ").append(marker).append("-ca\n");
      }
    }
    doc.append("users:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: ").append(marker).append("-secret-token\n");
      if (fullCredentials) {
        doc.append("    client-key-data: ").append(marker).append("-key\n")
            .append("    client-certificate-data: ").append(marker).append("-cert\n");
      }
    }
    doc.append("contexts:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append('\n')
          .append("  context:\n")
          .append("    cluster: ").append(ctx).append("-cluster\n")
          .append("    user: ").append(ctx).append("-user\n");
    }
    doc.append("current-context: ").append(contexts[0]).append('\n');
    return doc.toString();
  }

  private static void configMap(String namespace, String name) {
    clientA
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .addToData("k", "v")
                .build())
        .createOr(NonDeletingOperation::patch);
  }

  // ------------------------------------------------------------- api calls

  private ResponseEntity<String> upload(HttpHeaders headers, String name, String kubeconfig) {
    HttpHeaders multipart = new HttpHeaders();
    if (headers != null) {
      multipart.putAll(headers);
    }
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    return restTemplate.postForEntity(
        api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> adminCreate(
      String name, String kubeconfig, String subjects, String groups) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(adminHeaders());
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    if (subjects != null) {
      body.add("allowedSubjects", subjects);
    }
    if (groups != null) {
      body.add("allowedGroups", groups);
    }
    return restTemplate.postForEntity(
        api("/api/admin/clusters"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        api(path), method, new HttpEntity<>(body, headers), String.class);
  }

  private ResponseEntity<String> saved(HttpHeaders headers) {
    return request(headers, HttpMethod.GET, "/api/kubeconfigs/saved", null);
  }

  private ResponseEntity<String> connect(HttpHeaders headers, String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    return request(headers, HttpMethod.POST, "/api/clusters/" + context + "/connect", body);
  }

  private void connectAndTrack(HttpHeaders headers, String context, String protection) {
    assertThat(connect(headers, context, protection).getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(
        () ->
            request(headers, HttpMethod.POST, "/api/clusters/" + context + "/disconnect", null));
  }

  private String unlock(HttpHeaders headers, String context) throws Exception {
    ResponseEntity<String> response =
        request(headers, HttpMethod.POST, "/api/clusters/" + context + "/unlock", null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = MAPPER.readTree(response.getBody()).get("grant").asString();
    assertThat(grant).isNotBlank();
    return grant;
  }

  /** The probe mutation: an action delete — always inside the interceptor's path scope. */
  private ResponseEntity<String> deleteConfigMap(
      HttpHeaders headers, String context, String name, String grant) {
    HttpHeaders merged = new HttpHeaders();
    merged.putAll(headers);
    if (grant != null) {
      merged.set("X-Unlock-Grant", grant);
    }
    return request(
        merged,
        HttpMethod.POST,
        "/api/clusters/" + context + "/kinds/configmaps/ns/" + name + "/delete",
        Map.of());
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static Set<String> names(JsonNode entries) {
    Set<String> out = new LinkedHashSet<>();
    for (JsonNode entry : entries) {
      out.add(entry.get("name").asString());
    }
    return out;
  }

  private static void assertNoCredentialMaterial(String description, String body) {
    if (body == null) {
      return;
    }
    assertThat(body)
        .as("%s must carry no kubeconfig/credential material", description)
        .doesNotContain(
            "MARKER",
            "secret-token",
            "apiVersion",
            "certificate-authority-data",
            "client-key-data",
            "client-certificate-data",
            "ciphertext",
            "nonce",
            "users:",
            "clusters:");
  }

  // ------------------------------------------------------------- REQ-309

  /**
   * Every phase-4 surface requires an authenticated principal under
   * hosted — no anonymous reads or writes. Safe methods answer 401;
   * mutating verbs are denied as 403 (Spring Security's access-denied for
   * unauthenticated writes) before any controller runs.
   */
  @Test
  void unauthenticated_saved_requests_are_denied() {
    for (String path :
        List.of("/api/kubeconfigs/saved", "/api/kubeconfigs/saved/a-personal")) {
      ResponseEntity<String> denied =
          restTemplate.exchange(api(path), HttpMethod.GET, null, String.class);
      assertThat(denied.getStatusCode())
          .as("GET %s must require authentication", path)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
      assertNoCredentialMaterial("unauth GET " + path, denied.getBody());
    }

    // The saved POST/DELETE family has no hosted route at all — and no
    // anonymous request reaches the decision.
    MultiValueMap<String, Object> uploadBody = new LinkedMultiValueMap<>();
    uploadBody.add("name", "anon");
    uploadBody.add(
        "file",
        resource(
            kubeconfig("MARKER-anon", "https://MARKER-anon.example.com:6443", true, "anon-ctx")
                .getBytes(StandardCharsets.UTF_8)));
    HttpHeaders multipart = new HttpHeaders();
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    assertThat(
            restTemplate
                .postForEntity(
                    api("/api/kubeconfigs/saved"), new HttpEntity<>(uploadBody, multipart),
                    String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(
            restTemplate
                .exchange(api("/api/kubeconfigs/saved/a-personal"), HttpMethod.DELETE, null,
                    String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    // Connect — the policy-gated leg — is denied to anonymous callers too.
    assertThat(
            restTemplate
                .exchange(api("/api/clusters/a-vault-ctx/connect"), HttpMethod.POST, null,
                    String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
  }

  /**
   * Same-owner leg: A's listing is her own vault entries
   * ({@code source=private}) plus exactly the registry entries her
   * subject/groups permit ({@code source=shared}) — metadata only. B's
   * vault entries and the registry entry that permits nobody contribute
   * nothing.
   */
  @Test
  void owner_lists_own_private_and_permitted_shared_entries() throws Exception {
    assertThat(
            upload(
                    userAHeaders(),
                    "a-personal",
                    kubeconfig("MARKER-a", "https://MARKER-a.example.com:6443", true, "a-vault-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            upload(
                    userBHeaders(),
                    "b-personal",
                    kubeconfig("MARKER-b", "https://MARKER-b.example.com:6443", true, "b-vault-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            adminCreate(
                    "shared-a",
                    kubeconfig(
                        "MARKER-shared", "https://MARKER-shared.example.com:6443", true,
                        "shared-a-ctx"),
                    "user-a",
                    "")
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            adminCreate(
                    "shared-none",
                    kubeconfig(
                        "MARKER-none", "https://MARKER-none.example.com:6443", true,
                        "shared-none-ctx"),
                    "",
                    "")
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    ResponseEntity<String> response = saved(userAHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(names(entries)).containsExactlyInAnyOrder("a-personal", "shared-a");

    JsonNode personal = null;
    JsonNode shared = null;
    for (JsonNode entry : entries) {
      if ("a-personal".equals(entry.get("name").asString())) {
        personal = entry;
      }
      if ("shared-a".equals(entry.get("name").asString())) {
        shared = entry;
      }
    }
    assertThat(personal.get("source").asString()).isEqualTo("private");
    assertThat(personal.get("contexts").toString()).contains("a-vault-ctx");
    assertThat(shared.get("source").asString()).isEqualTo("shared");
    assertThat(shared.get("contexts").toString()).contains("shared-a-ctx");

    // B's vault entry, its contexts, the nobody-permitted shared cluster,
    // and every credential marker must all be absent — existence included.
    assertThat(response.getBody())
        .doesNotContain("b-personal", "b-vault-ctx", "shared-none", "shared-none-ctx");
    assertNoCredentialMaterial("A's saved listing", response.getBody());
  }

  /**
   * Cross-owner leg: A's saved entries and contexts are invisible to B —
   * in the listing, in {@code /api/contexts}, on every saved verb, and at
   * connect. Invisible == unknown: B gets flat 404s, never an existence
   * oracle.
   */
  @Test
  void cross_owner_visibility_leaks_nothing() throws Exception {
    assertThat(
            upload(
                    userAHeaders(),
                    "a-personal",
                    kubeconfig("MARKER-a", "https://MARKER-a.example.com:6443", true, "a-vault-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            upload(
                    userBHeaders(),
                    "b-personal",
                    kubeconfig("MARKER-b", "https://MARKER-b.example.com:6443", true, "b-vault-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(
            adminCreate(
                    "shared-a",
                    kubeconfig(
                        "MARKER-shared", "https://MARKER-shared.example.com:6443", true,
                        "shared-a-ctx"),
                    "user-a",
                    "")
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    HttpHeaders b = userBHeaders();

    // B's listing: her own entry only — nothing of A's leaks, existence included.
    ResponseEntity<String> bList = saved(b);
    assertThat(bList.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(names(MAPPER.readTree(bList.getBody())))
        .containsExactlyInAnyOrder("b-personal");
    assertThat(bList.getBody())
        .doesNotContain("a-personal", "a-vault-ctx", "shared-a", "shared-a-ctx");
    assertNoCredentialMaterial("B's saved listing", bList.getBody());

    // The credential listing agrees: none of A's contexts exist for B.
    ResponseEntity<String> bContexts = request(b, HttpMethod.GET, "/api/contexts", null);
    assertThat(bContexts.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(bContexts.getBody())
        .doesNotContain("a-vault-ctx", "shared-a-ctx")
        .contains("b-vault-ctx");

    // Every saved verb on A's entry name answers the same flat 404/405 —
    // no route under hosted can address another user's entry.
    ResponseEntity<String> bGet =
        request(b, HttpMethod.GET, "/api/kubeconfigs/saved/a-personal", null);
    assertThat(bGet.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertNoCredentialMaterial("B GET on A's entry", bGet.getBody());
    assertThat(request(b, HttpMethod.DELETE, "/api/kubeconfigs/saved/a-personal", null)
            .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(request(b, HttpMethod.POST, "/api/kubeconfigs/saved", Map.of("name", "x"))
            .getStatusCode())
        .as("no saved-write route under hosted — method mismatch on the read-only path")
        .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);

    // Connect — the gated leg — cannot reach a context B cannot see.
    assertThat(connect(b, "a-vault-ctx", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(connect(b, "shared-a-ctx", null).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // A's own name-addressed read is 404 too — entries are listed, never
    // fetched, so the route shape itself leaks nothing.
    assertThat(
            request(userAHeaders(), HttpMethod.GET, "/api/kubeconfigs/saved/a-personal", null)
                .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // And A's entries survive all of it untouched.
    assertThat(names(MAPPER.readTree(saved(userAHeaders()).getBody())))
        .containsExactlyInAnyOrder("a-personal", "shared-a");
  }

  /**
   * The saved family is read-only under hosted — writes were never
   * mapped: the local {@code SavedKubeconfigsController} is
   * {@code @Profile("local")} and uploads/deletes belong to the vault
   * endpoints instead. Even the owner gets denied-not-implemented
   * answers, never a 2xx and never a write.
   */
  @Test
  void saved_writes_have_no_route_under_hosted() throws Exception {
    HttpHeaders a = userAHeaders();
    assertThat(
            upload(a, "a-personal",
                kubeconfig("MARKER-a", "https://MARKER-a.example.com:6443", true, "a-vault-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    assertThat(request(a, HttpMethod.POST, "/api/kubeconfigs/saved", Map.of("name", "x"))
            .getStatusCode())
        .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
    assertThat(request(a, HttpMethod.DELETE, "/api/kubeconfigs/saved/a-personal", null)
            .getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    // DELETE /api/kubeconfigs/saved resolves to the vault route
    // DELETE /api/kubeconfigs/{id} with id="saved" — the long conversion
    // fails at 400, still never a write.
    assertThat(request(a, HttpMethod.DELETE, "/api/kubeconfigs/saved", null).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(request(a, HttpMethod.PUT, "/api/kubeconfigs/saved", Map.of()).getStatusCode())
        .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);

    // No write reached the store — A's listing is untouched.
    assertThat(names(MAPPER.readTree(saved(a).getBody())))
        .containsExactlyInAnyOrder("a-personal");
  }

  /**
   * Connect remains the policy-gated leg under hosted: a session on a
   * protected context denies mutations {@code locked} without a grant and
   * admits with a live unlock grant; read-only denies unconditionally —
   * identical verdicts to ambient local-mode connections.
   */
  @Test
  void connect_remains_the_policy_gated_leg() throws Exception {
    HttpHeaders a = userAHeaders();
    assertThat(
            upload(
                    a,
                    "a-live",
                    kubeconfig("MARKER-live", clusterA.url("/"), false, "a-live-ctx", "a-live-ro"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    configMap("ns", "cm-live");
    configMap("ns", "cm-ro");

    // PROTECTED — denied locked without a grant, admitted with one.
    connectAndTrack(a, "a-live-ctx", "PROTECTED");
    ResponseEntity<String> denied = deleteConfigMap(a, "a-live-ctx", "cm-live", null);
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("locked");
    assertNoCredentialMaterial("locked denial", denied.getBody());
    assertThat(deleteConfigMap(a, "a-live-ctx", "cm-live", "bogus-grant").getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    String grant = unlock(a, "a-live-ctx");
    ResponseEntity<String> granted = deleteConfigMap(a, "a-live-ctx", "cm-live", grant);
    assertThat(granted.getStatusCode())
        .as("a live grant admits the mutation to its handler (body: %s)", granted.getBody())
        .isNotEqualTo(HttpStatus.FORBIDDEN);
    assertThat(granted.getBody()).doesNotContain("mutation_denied");

    // READ_ONLY — denied unconditionally; a presented grant cannot unlock it.
    connectAndTrack(a, "a-live-ro", "READ_ONLY");
    assertThat(deleteConfigMap(a, "a-live-ro", "cm-ro", null).getBody())
        .contains("mutation_denied")
        .contains("read_only");
    assertThat(deleteConfigMap(a, "a-live-ro", "cm-ro", grant).getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
  }

  /**
   * The dedicated credential-material sweep: with marker-laden vault and
   * registry fixtures live, every saved-family response — listings and
   * error bodies alike — carries metadata only. No kubeconfig bytes, no
   * credential stanzas, no vault fields.
   */
  @Test
  void response_bodies_carry_no_credential_material() throws Exception {
    upload(
        userAHeaders(),
        "a-personal",
        kubeconfig("MARKER-a", "https://MARKER-a.example.com:6443", true, "a-vault-ctx"));
    adminCreate(
        "shared-a",
        kubeconfig("MARKER-shared", "https://MARKER-shared.example.com:6443", true, "shared-a-ctx"),
        "user-a",
        "");

    ResponseEntity<String> list = saved(userAHeaders());
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertNoCredentialMaterial("A's saved listing", list.getBody());
    // The uniform entry shape — exactly {name, source, addedAt, contexts}.
    for (JsonNode entry : MAPPER.readTree(list.getBody())) {
      List<String> fields = new ArrayList<>();
      entry.propertyNames().forEach(fields::add);
      assertThat(fields).containsExactlyInAnyOrder("name", "source", "addedAt", "contexts");
    }

    ResponseEntity<String> notFound =
        request(userBHeaders(), HttpMethod.GET, "/api/kubeconfigs/saved/a-personal", null);
    assertThat(notFound.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertNoCredentialMaterial("404 body", notFound.getBody());
  }
}
