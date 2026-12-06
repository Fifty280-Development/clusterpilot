package io.github.fifty280.cluster.pilot.api;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.hosted.authz.VisibleContextCache;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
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
 * REQ-306 — the hosted half of the {@code /start} listing:
 * {@code GET /api/kubeconfigs/saved} aggregates the caller's own vault
 * kubeconfigs ({@code source=private}) plus the admin-registry kubeconfigs
 * the caller's policy admits ({@code source=shared}) as metadata only —
 * {@code {name, source, addedAt, contexts[]}}.
 *
 * <p>Fixture principals (real bearer tokens through the hosted security
 * chain, the {@code AdminRegistryIT} pattern):
 * <ul>
 *   <li>{@code admin-1} — {@code roles=[admin]}; registers shared clusters.
 *   <li>{@code user-a} — {@code groups=[team-x]}; owns a vault entry, is
 *       permitted to two shared clusters (one by subject, one by group).
 *   <li>{@code user-b} — {@code groups=[team-y]}; owns a vault entry, is
 *       permitted to one shared cluster by subject only.
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedSavedKubeconfigsIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String ADMIN = "admin-1";
  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  /** A parseable kubeconfig whose context name and user token embed the
   * given marker, so response bodies can be scanned for credential material
   * and context names can be matched exactly. */
  private static String kubeconfig(String contextName) {
    return """
        apiVersion: v1
        kind: Config
        clusters:
        - name: %s-cluster
          cluster:
            server: https://%s.example.com:6443
            insecure-skip-tls-verify: true
        users:
        - name: %s-user
          user:
            token: %s-secret-token
        contexts:
        - name: %s
          context:
            cluster: %s-cluster
            user: %s-user
        - name: %s-second
          context:
            cluster: %s-cluster
            user: %s-user
        current-context: %s
        """
        .formatted(
            contextName, contextName, contextName, contextName, contextName, contextName,
            contextName, contextName, contextName, contextName, contextName);
  }

  private static MockOidcServer oidc;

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
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:hosted-saved-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @AfterAll
  static void stopOidc() {
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  @Autowired JdbcTemplate jdbc;

  @Autowired VisibleContextCache visibleContexts;

  @BeforeEach
  void clean() {
    // Join tables first — they FK into admin_clusters.
    jdbc.update("DELETE FROM admin_cluster_subjects");
    jdbc.update("DELETE FROM admin_cluster_groups");
    jdbc.update("DELETE FROM admin_clusters");
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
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

  // ------------------------------------------------------------- api calls

  private ResponseEntity<String> upload(HttpHeaders headers, String name, String kubeconfig) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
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

  private ResponseEntity<String> saved(HttpHeaders headers) {
    return restTemplate.exchange(
        api("/api/kubeconfigs/saved"), HttpMethod.GET, new HttpEntity<>(headers), String.class);
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static JsonNode entryNamed(JsonNode entries, String name) {
    for (JsonNode entry : entries) {
      if (name.equals(entry.get("name").asString())) {
        return entry;
      }
    }
    return null;
  }

  private static Set<String> names(JsonNode entries) {
    Set<String> out = new LinkedHashSet<>();
    for (JsonNode entry : entries) {
      out.add(entry.get("name").asString());
    }
    return out;
  }

  private static Set<String> fieldNames(JsonNode entry) {
    Set<String> out = new LinkedHashSet<>();
    for (String key : entry.propertyNames()) {
      out.add(key);
    }
    return out;
  }

  private static Set<String> contextsOf(JsonNode entry) {
    Set<String> out = new LinkedHashSet<>();
    for (JsonNode context : entry.get("contexts")) {
      out.add(context.asString());
    }
    return out;
  }

  // ------------------------------------------------------------- REQ-306

  @Test
  void user_sees_own_private_entries_and_permitted_shared_only() throws Exception {
    assertThat(upload(userAHeaders(), "a-personal", kubeconfig("a-vault-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(upload(userBHeaders(), "b-personal", kubeconfig("b-vault-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    adminCreate("shared-a", kubeconfig("shared-a-ctx"), "user-a", "");
    adminCreate("shared-x", kubeconfig("shared-x-ctx"), "", "team-x");
    adminCreate("shared-b", kubeconfig("shared-b-ctx"), "user-b", "");

    // user-a: own vault entry (private) + shared-a (subject) + shared-x (group).
    // NOT b-personal (another user's vault) and NOT shared-b (policy excludes).
    ResponseEntity<String> response = saved(userAHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(names(entries))
        .containsExactlyInAnyOrder("a-personal", "shared-a", "shared-x");

    JsonNode personal = entryNamed(entries, "a-personal");
    assertThat(personal.get("source").asString()).isEqualTo("private");
    assertThat(personal.get("addedAt").asString()).isNotBlank();
    assertThat(contextsOf(personal))
        .containsExactlyInAnyOrder("a-vault-ctx", "a-vault-ctx-second");

    JsonNode shared = entryNamed(entries, "shared-a");
    assertThat(shared.get("source").asString()).isEqualTo("shared");
    assertThat(shared.get("addedAt").asString()).isNotBlank();
    assertThat(contextsOf(shared))
        .containsExactlyInAnyOrder("shared-a-ctx", "shared-a-ctx-second");

    assertThat(entryNamed(entries, "shared-x").get("source").asString()).isEqualTo("shared");
  }

  @Test
  void another_users_vault_and_excluded_shared_are_invisible() throws Exception {
    upload(userAHeaders(), "a-personal", kubeconfig("a-vault-ctx"));
    upload(userBHeaders(), "b-personal", kubeconfig("b-vault-ctx"));
    adminCreate("shared-a", kubeconfig("shared-a-ctx"), "user-a", "");
    adminCreate("shared-b", kubeconfig("shared-b-ctx"), "user-b", "");

    // user-b: own vault entry + shared-b only. A's vault entry and the
    // A-only shared cluster contribute nothing — existence is not leaked.
    ResponseEntity<String> response = saved(userBHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(names(entries)).containsExactlyInAnyOrder("b-personal", "shared-b");
    assertThat(entryNamed(entries, "b-personal").get("source").asString()).isEqualTo("private");
    assertThat(entryNamed(entries, "shared-b").get("source").asString()).isEqualTo("shared");

    assertThat(response.getBody())
        .as("A's vault entry and the excluded shared cluster must not leak")
        .doesNotContain("a-personal", "a-vault-ctx", "shared-a", "shared-a-ctx");
  }

  @Test
  void response_bodies_never_carry_kubeconfig_material() throws Exception {
    upload(userAHeaders(), "a-personal", kubeconfig("a-vault-ctx"));
    adminCreate("shared-a", kubeconfig("shared-a-ctx"), "user-a", "");

    ResponseEntity<String> response = saved(userAHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(entries).hasSize(2);

    // Uniform local-mode shape: exactly {name, source, addedAt, contexts}.
    for (JsonNode entry : entries) {
      assertThat(fieldNames(entry))
          .containsExactlyInAnyOrder("name", "source", "addedAt", "contexts");
      assertThat(entry.get("source").asString()).isIn("private", "shared");
    }

    assertThat(response.getBody())
        .as("no kubeconfig bytes, tokens, server URLs, or sealed material")
        .doesNotContain(
            "secret-token",
            "example.com",
            "ciphertext",
            "nonce",
            "kubeconfig",
            "apiVersion");
  }

  @Test
  void admin_sees_every_shared_cluster() throws Exception {
    adminCreate("shared-a", kubeconfig("shared-a-ctx"), "user-a", "");
    adminCreate("shared-none", kubeconfig("shared-none-ctx"), "", "");

    ResponseEntity<String> response = saved(adminHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    // Admin bypass: every registered shared cluster is visible, even the one
    // whose policy permits nobody.
    assertThat(names(entries)).containsExactlyInAnyOrder("shared-a", "shared-none");
    for (JsonNode entry : entries) {
      assertThat(entry.get("source").asString()).isEqualTo("shared");
    }
  }

  @Test
  void empty_state_returns_empty_list() throws Exception {
    ResponseEntity<String> response = saved(userAHeaders());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(response.getBody())).isEmpty();
  }

  @Test
  void unauthenticated_request_is_401() {
    assertThat(
            restTemplate
                .exchange(api("/api/kubeconfigs/saved"), HttpMethod.GET, null, String.class)
                .getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }
}
