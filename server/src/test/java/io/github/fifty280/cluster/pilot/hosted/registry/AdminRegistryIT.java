package io.github.fifty280.cluster.pilot.hosted.registry;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.hosted.authz.VisibleContextCache;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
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
 * REQ-014.2 / REQ-014.5 — the admin shared-cluster registry plus per-principal
 * visibility over the composite credential source.
 *
 * <p>Fixture principals (all real bearer tokens through the hosted security
 * chain):
 * <ul>
 *   <li>{@code admin-1} — carries {@code roles=[admin]}; registry CRUD +
 *       sees every shared cluster.
 *   <li>{@code user-a} — carries {@code groups=[team-x]}; owns one vault
 *       kubeconfig, permitted to two of three shared clusters (one by
 *       subject list, one by group claim).
 *   <li>{@code user-b} — carries {@code groups=[team-y]}; permitted to one
 *       shared cluster by subject list only.
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class AdminRegistryIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String ADMIN = "admin-1";
  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  /** kubeconfig material whose API server is guaranteed unreachable — connect
   * attempts fail fast (connection refused), so permitted-vs-denied can be
   * distinguished by 502 (material served, probe failed) vs 404 (no material). */
  private static String kubeconfig(String contextName) {
    return """
        apiVersion: v1
        kind: Config
        clusters:
        - name: %s-cluster
          cluster:
            server: https://127.0.0.1:1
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
        current-context: %s
        """
        .formatted(contextName, contextName, contextName, contextName, contextName, contextName, contextName);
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
        () -> "jdbc:h2:mem:admin-registry-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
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
    // The JDBC wipe bypasses the API write edges — drop cached visible sets.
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

  private ResponseEntity<String> upload(HttpHeaders headers, String name, byte[] fileBytes) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(fileBytes));
    return restTemplate.postForEntity(
        api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> adminCreate(
      HttpHeaders headers, String name, String kubeconfig, String subjects, String groups) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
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

  private ResponseEntity<String> adminList(HttpHeaders headers) {
    return restTemplate.exchange(
        api("/api/admin/clusters"), HttpMethod.GET, new HttpEntity<>(headers), String.class);
  }

  private ResponseEntity<String> adminUpdate(
      HttpHeaders headers,
      long id,
      String name,
      String kubeconfig,
      String subjects,
      String groups) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    if (name != null) {
      body.add("name", name);
    }
    if (kubeconfig != null) {
      body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    }
    if (subjects != null) {
      body.add("allowedSubjects", subjects);
    }
    if (groups != null) {
      body.add("allowedGroups", groups);
    }
    return restTemplate.exchange(
        api("/api/admin/clusters/" + id),
        HttpMethod.PUT,
        new HttpEntity<>(body, multipart),
        String.class);
  }

  private ResponseEntity<String> adminDelete(HttpHeaders headers, long id) {
    return restTemplate.exchange(
        api("/api/admin/clusters/" + id),
        HttpMethod.DELETE,
        new HttpEntity<>(headers),
        String.class);
  }

  private ResponseEntity<String> contexts(HttpHeaders headers) {
    return restTemplate.exchange(
        api("/api/contexts"), HttpMethod.GET, new HttpEntity<>(headers), String.class);
  }

  private ResponseEntity<String> connect(HttpHeaders headers, String context) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/connect"),
        HttpMethod.POST,
        new HttpEntity<>(headers),
        String.class);
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static Set<String> contextNames(ResponseEntity<String> response) throws Exception {
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode body = MAPPER.readTree(response.getBody());
    Set<String> names = new LinkedHashSet<>();
    for (JsonNode node : body) {
      names.add(node.get("name").asString());
    }
    return names;
  }

  private static long idOf(ResponseEntity<String> created) throws Exception {
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    return MAPPER.readTree(created.getBody()).get("id").asLong();
  }

  // ------------------------------------------------------------- REQ-014.2

  @Test
  void visibility_lists_exactly_personal_plus_permitted_shared() throws Exception {
    upload(userAHeaders(), "mine", kubeconfig("vault-a-ctx").getBytes(StandardCharsets.UTF_8));
    adminCreate(adminHeaders(), "shared-a", kubeconfig("shared-a-ctx"), "user-a", "");
    adminCreate(adminHeaders(), "shared-x", kubeconfig("shared-x-ctx"), "", "team-x");
    adminCreate(adminHeaders(), "shared-b", kubeconfig("shared-b-ctx"), "user-b", "");

    // user-a: 1 personal + shared-a (subject) + shared-x (group). NOT shared-b.
    assertThat(contextNames(contexts(userAHeaders())))
        .containsExactlyInAnyOrder("vault-a-ctx", "shared-a-ctx", "shared-x-ctx");

    // user-b: no vault entries + shared-b (subject). team-y matches nothing.
    assertThat(contextNames(contexts(userBHeaders())))
        .containsExactlyInAnyOrder("shared-b-ctx");

    // Admin sees every registered shared cluster (plus their own vault, empty).
    assertThat(contextNames(contexts(adminHeaders())))
        .containsExactlyInAnyOrder("shared-a-ctx", "shared-x-ctx", "shared-b-ctx");
  }

  @Test
  void shared_cluster_material_is_only_served_to_permitted_principals() {
    adminCreate(adminHeaders(), "shared-a", kubeconfig("shared-a-ctx"), "user-a", "");

    // Permitted user reaches the (unreachable) cluster: kubeconfig material was
    // served, the probe failed → 502.
    assertThat(connect(userAHeaders(), "shared-a-ctx").getStatusCode())
        .isEqualTo(HttpStatus.BAD_GATEWAY);

    // Non-permitted users get no material at all → 404, identical to a
    // context that does not exist (existence is not leaked).
    assertThat(connect(userBHeaders(), "shared-a-ctx").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(connect(userBHeaders(), "no-such-context").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    // Another user's vault context is equally invisible.
    upload(userBHeaders(), "b-vault", kubeconfig("vault-b-ctx").getBytes(StandardCharsets.UTF_8));
    assertThat(connect(userAHeaders(), "vault-b-ctx").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void empty_access_policy_is_fail_closed() throws Exception {
    adminCreate(adminHeaders(), "shared-none", kubeconfig("shared-none-ctx"), "", "");

    assertThat(contextNames(contexts(userAHeaders()))).isEmpty();
    assertThat(contextNames(contexts(userBHeaders()))).isEmpty();

    // The administering principal still sees the cluster they own.
    assertThat(contextNames(contexts(adminHeaders())))
        .containsExactly("shared-none-ctx");
  }

  // ------------------------------------------------------------- REQ-014.5

  @Test
  void admin_crud_lifecycle_updates_visibility() throws Exception {
    long id = idOf(adminCreate(adminHeaders(), "team-cluster", kubeconfig("team-ctx"), "user-a", ""));

    // Create → summary carries id, name, and the stored policy.
    ResponseEntity<String> list = adminList(adminHeaders());
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(list.getBody());
    assertThat(entries).hasSize(1);
    assertThat(entries.get(0).get("name").asString()).isEqualTo("team-cluster");
    assertThat(entries.get(0).get("allowedSubjects").get(0).asString()).isEqualTo("user-a");
    assertThat(entries.get(0).has("ciphertext")).isFalse();
    assertThat(entries.get(0).has("kubeconfig")).isFalse();
    assertThat(contextNames(contexts(userAHeaders()))).containsExactly("team-ctx");
    assertThat(contextNames(contexts(userBHeaders()))).isEmpty();

    // Update: rename + re-point policy to user-b → visibility flips.
    ResponseEntity<String> updated =
        adminUpdate(adminHeaders(), id, "team-cluster-v2", null, "user-b", "");
    assertThat(updated.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(contextNames(contexts(userAHeaders()))).isEmpty();
    assertThat(contextNames(contexts(userBHeaders()))).containsExactly("team-ctx");

    // Update with a rotated kubeconfig → new context name is what users see.
    assertThat(
            adminUpdate(adminHeaders(), id, null, kubeconfig("rotated-ctx"), null, null)
                .getStatusCode())
        .isEqualTo(HttpStatus.OK);
    assertThat(contextNames(contexts(userBHeaders()))).containsExactly("rotated-ctx");

    // Delete → gone for everyone.
    assertThat(adminDelete(adminHeaders(), id).getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(contextNames(contexts(userBHeaders()))).isEmpty();
    assertThat(MAPPER.readTree(adminList(adminHeaders()).getBody())).isEmpty();
    assertThat(adminDelete(adminHeaders(), id).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void non_admin_registry_operations_are_forbidden() throws Exception {
    long id = idOf(adminCreate(adminHeaders(), "locked", kubeconfig("locked-ctx"), "user-a", ""));

    for (HttpHeaders headers : List.of(userAHeaders(), userBHeaders())) {
      assertThat(adminList(headers).getStatusCode())
          .as("non-admin registry list must be denied")
          .isEqualTo(HttpStatus.FORBIDDEN);
      assertThat(
              adminCreate(headers, "x", kubeconfig("x-ctx"), "user-a", "").getStatusCode())
          .as("non-admin registry create must be denied")
          .isEqualTo(HttpStatus.FORBIDDEN);
      assertThat(adminUpdate(headers, id, "x", null, "user-b", null).getStatusCode())
          .as("non-admin registry update must be denied")
          .isEqualTo(HttpStatus.FORBIDDEN);
      assertThat(adminDelete(headers, id).getStatusCode())
          .as("non-admin registry delete must be denied")
          .isEqualTo(HttpStatus.FORBIDDEN);
    }

    // The forbidden attempts changed nothing — user-a still sees exactly the
    // one permitted shared cluster.
    assertThat(contextNames(contexts(userAHeaders()))).containsExactly("locked-ctx");
  }

  @Test
  void unauthenticated_registry_operations_are_denied() {
    assertThat(restTemplate.getForEntity(api("/api/admin/clusters"), String.class).getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  void shared_kubeconfig_is_stored_encrypted() {
    adminCreate(adminHeaders(), "sealed", kubeconfig("sealed-ctx"), "user-a", "");

    List<Map<String, Object>> rows =
        jdbc.queryForList("SELECT nonce, ciphertext FROM admin_clusters");
    assertThat(rows).hasSize(1);
    Map<String, Object> row = rows.get(0);
    byte[] nonce = (byte[]) row.get("nonce");
    byte[] ciphertext = (byte[]) row.get("ciphertext");
    assertThat(nonce).hasSize(12);
    assertThat(ciphertext).isNotEqualTo(kubeconfig("sealed-ctx").getBytes(StandardCharsets.UTF_8));
    assertThat(new String(ciphertext, StandardCharsets.ISO_8859_1))
        .as("shared kubeconfig plaintext must never be recoverable from the row")
        .doesNotContain("sealed-ctx-secret-token")
        .doesNotContain("sealed-ctx");
  }
}
