package io.github.fifty280.cluster.pilot.hosted.vault;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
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
 * REQ-014.4 / REQ-014.3 — personal kubeconfig management scoped to the
 * authenticated principal, with ciphertext-only storage.
 *
 * <p>Two bearer-token principals ({@code user-a}, {@code user-b}) exercise the
 * real hosted security chain: user A uploads, lists, and deletes own entries;
 * user B referencing A's entry id gets 404; the raw DB row holds ciphertext +
 * nonce only — never the kubeconfig plaintext.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class KubeconfigsControllerIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static final String KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: vault-it-cluster
        cluster:
          server: https://vault-it.example.com:6443
          insecure-skip-tls-verify: true
      users:
      - name: vault-it-user
        user:
          token: vault-it-plaintext-token-xyz
      contexts:
      - name: vault-it-ctx
        context:
          cluster: vault-it-cluster
          user: vault-it-user
      current-context: vault-it-ctx
      """;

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
        () -> "jdbc:h2:mem:kubeconfigs-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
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

  @BeforeEach
  void cleanVault() {
    jdbc.update("DELETE FROM user_kubeconfigs");
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static HttpHeaders bearer(String subject) {
    HttpHeaders headers = new HttpHeaders();
    headers.add("Authorization", "Bearer " + oidc.bearerToken(subject));
    return headers;
  }

  private ResponseEntity<String> upload(String subject, String name, byte[] fileBytes) {
    HttpHeaders headers = bearer(subject);
    headers.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add(
        "file",
        new ByteArrayResource(fileBytes) {
          @Override
          public String getFilename() {
            return "kubeconfig.yaml";
          }
        });
    return restTemplate.postForEntity(
        api("/api/kubeconfigs"), new HttpEntity<>(body, headers), String.class);
  }

  private ResponseEntity<String> list(String subject) {
    return restTemplate.exchange(
        api("/api/kubeconfigs"), HttpMethod.GET, new HttpEntity<>(bearer(subject)), String.class);
  }

  private ResponseEntity<String> delete(String subject, long id) {
    return restTemplate.exchange(
        api("/api/kubeconfigs/" + id),
        HttpMethod.DELETE,
        new HttpEntity<>(bearer(subject)),
        String.class);
  }

  private ResponseEntity<String> contexts(String subject) {
    return restTemplate.exchange(
        api("/api/contexts"), HttpMethod.GET, new HttpEntity<>(bearer(subject)), String.class);
  }

  // ------------------------------------------------------------- REQ-014.4

  @Test
  void owner_can_upload_list_and_delete_own_kubeconfigs() throws Exception {
    ResponseEntity<String> created =
        upload(USER_A, "mine", KUBECONFIG.getBytes(StandardCharsets.UTF_8));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    long id = MAPPER.readTree(created.getBody()).get("id").asLong();

    ResponseEntity<String> listing = list(USER_A);
    assertThat(listing.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(listing.getBody());
    assertThat(entries).hasSize(1);
    assertThat(entries.get(0).get("id").asLong()).isEqualTo(id);
    assertThat(entries.get(0).get("name").asString()).isEqualTo("mine");
    assertThat(entries.get(0).has("ciphertext")).isFalse();

    assertThat(delete(USER_A, id).getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(MAPPER.readTree(list(USER_A).getBody())).isEmpty();
    // Deleting it again is a clean 404.
    assertThat(delete(USER_A, id).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void cross_user_access_to_another_users_entry_is_denied() throws Exception {
    long id =
        MAPPER.readTree(
                upload(USER_A, "user-a-config", KUBECONFIG.getBytes(StandardCharsets.UTF_8))
                    .getBody())
            .get("id")
            .asLong();

    // User B sees none of A's entries.
    ResponseEntity<String> bListing = list(USER_B);
    assertThat(bListing.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(bListing.getBody())).isEmpty();

    // User B cannot delete (or otherwise address) A's entry: 404 — existence
    // is not leaked.
    assertThat(delete(USER_B, id).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    // A's entry is untouched.
    assertThat(MAPPER.readTree(list(USER_A).getBody())).hasSize(1);
  }

  @Test
  void unauthenticated_requests_are_denied() {
    ResponseEntity<String> response =
        restTemplate.getForEntity(api("/api/kubeconfigs"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  void unparseable_upload_is_rejected() {
    ResponseEntity<String> response =
        upload(USER_A, "junk", "definitely not yaml: [".getBytes(StandardCharsets.UTF_8));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @Test
  void upload_rejection_body_carries_the_reason() throws Exception {
    // REQ-304.3 — the /start page surfaces server validation errors
    // verbatim; the hosted upload must put the reason in an {"error": …}
    // body like SavedKubeconfigsController does, not Boot's default
    // {timestamp,status,error:"Bad Request",path} which drops it.
    ResponseEntity<String> response =
        upload(USER_A, "junk", "definitely not yaml: [".getBytes(StandardCharsets.UTF_8));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(MAPPER.readTree(response.getBody()).get("error").asString())
        .isEqualTo("file is not a valid kubeconfig");
  }

  // ------------------------------------------------------------- REQ-014.3

  @Test
  void uploaded_kubeconfig_is_stored_as_ciphertext_with_per_record_nonce() {
    byte[] plaintext = KUBECONFIG.getBytes(StandardCharsets.UTF_8);
    upload(USER_A, "enc-1", plaintext);
    upload(USER_A, "enc-2", plaintext);

    List<Map<String, Object>> rows =
        jdbc.queryForList("SELECT nonce, ciphertext FROM user_kubeconfigs");
    assertThat(rows).hasSize(2);

    for (Map<String, Object> row : rows) {
      byte[] nonce = (byte[]) row.get("nonce");
      byte[] ciphertext = (byte[]) row.get("ciphertext");
      assertThat(nonce).hasSize(12);
      assertThat(ciphertext).isNotEqualTo(plaintext);
      assertThat(new String(ciphertext, StandardCharsets.ISO_8859_1))
          .as("kubeconfig plaintext must never be recoverable from the stored row")
          .doesNotContain("vault-it-plaintext-token-xyz")
          .doesNotContain("vault-it.example.com");
    }
    // Per-record nonce: identical plaintext uploaded twice → different
    // nonce and ciphertext.
    byte[] nonce1 = (byte[]) rows.get(rows.size() - 2).get("nonce");
    byte[] nonce2 = (byte[]) rows.get(rows.size() - 1).get("nonce");
    assertThat(nonce1).isNotEqualTo(nonce2);
    assertThat(rows.get(rows.size() - 2).get("ciphertext"))
        .isNotEqualTo(rows.get(rows.size() - 1).get("ciphertext"));
  }

  @Test
  void vault_serves_contexts_to_the_owner_only() throws Exception {
    upload(USER_A, "ctx-config", KUBECONFIG.getBytes(StandardCharsets.UTF_8));

    ResponseEntity<String> aContexts = contexts(USER_A);
    assertThat(aContexts.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode aBody = MAPPER.readTree(aContexts.getBody());
    assertThat(aBody.toString())
        .as("owner sees the uploaded kubeconfig's context")
        .contains("vault-it-ctx");

    ResponseEntity<String> bContexts = contexts(USER_B);
    assertThat(bContexts.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(bContexts.getBody())
        .as("another user's contexts never leak")
        .doesNotContain("vault-it-ctx");
  }

  @Test
  void tampered_vault_record_fails_instead_of_decrypting() {
    upload(USER_A, "tamper-me", KUBECONFIG.getBytes(StandardCharsets.UTF_8));

    int updated =
        jdbc.update(
            "UPDATE user_kubeconfigs SET ciphertext = ? WHERE name = ?",
            new byte[] {9, 9, 9, 9, 9},
            "tamper-me");
    assertThat(updated).isEqualTo(1);

    // The context listing touches the row: a GCM tag failure must surface as
    // an error — never a partial decrypt or silent skip leaking data.
    assertThat(contexts(USER_A).getStatusCode())
        .isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
  }
}
