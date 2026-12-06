package io.github.fifty280.cluster.pilot.hosted.authz;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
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
 * Phase-6 Task 8 (ConOps §6) — hosted-mode per-user scoping for the table
 * route's new filter params, the {@code Phase5EndpointScopingIT} (REQ-404)
 * / {@code Phase2EndpointScopingIT} (REQ-107.3) mirror for phase 6.
 *
 * <p><b>Surface inventory — phase 6 adds NO new REST routes.</b> That is a
 * deliberate inventory, not an omission: the phase-6 REST delta is two
 * optional query params — {@code owner} (ownerReference uid) and {@code
 * selector} (label selector) — on the pre-existing
 * {@code GET /api/clusters/{ctx}/kinds/{kind}/table} route. The scoping
 * contract under test is therefore the one already enforced by {@link
 * ClusterAuthorizationInterceptor} + the security filter chain, exercised
 * through the new params:
 *
 * <ul>
 *   <li>Same-owner leg — principal A reads own connection's filtered
 *       table: {@code 200} with the filtered row set.
 *   <li>Cross-owner leg — B's filtered reads of A's context answer the
 *       flat {@code 404} the visibility interceptor produces — identical
 *       to a ghost context, so existence is not leaked; mutating verbs
 *       answer the same uniform verdict a ghost context gets, again no
 *       oracle.
 *   <li>Unauthenticated leg — the security filter answers {@code 401} on
 *       the safe reads and {@code 403} on mutating verbs before any
 *       controller or interceptor runs.
 *   <li>Malformed params keep their verdicts: {@code 400} for the owner
 *       (the selector grammar rejects junk), still {@code 404} for a
 *       non-owner — visibility is decided before the controller parses
 *       params, so a 400-able context is not distinguishable from a
 *       ghost — and {@code 401} unauthenticated. Never {@code 500}.
 *   <li>Body scan — every filtered table response (and every error body)
 *       carries zero credential material: no kubeconfig bytes, tokens,
 *       credential stanzas, or vault fields.
 * </ul>
 *
 * <p>Fixture: {@code user-a} ({@code groups=[team-x]}) holds the vault
 * kubeconfig whose {@code a-tbl-ctx} context points at {@code clusterA} —
 * a plain CRUD mock holding three pods in namespace {@code hx}:
 * {@code web-1}/{@code web-2} labeled {@code app=web} owned by uid
 * {@code owner-h6}; {@code db-1} labeled {@code app=db}, unowned. The
 * kubeconfig's user token embeds a {@code MARKER-…} canary so every
 * response body can be scanned for leaks.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class Phase6EndpointScopingIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static final String CTX = "a-tbl-ctx";
  private static final String NS = "hx";
  private static final String OWNER_UID = "owner-h6";
  private static final Set<String> WEB_PODS = Set.of("web-1", "web-2");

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
        () -> "jdbc:h2:mem:phase6-scoping-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    clusterA = startMockServer();
    clientA = clusterA.createClient();
    pod(clientA, "web-1", Map.of("app", "web"), ownerRef());
    pod(clientA, "web-2", Map.of("app", "web"), ownerRef());
    pod(clientA, "db-1", Map.of("app", "db"), null);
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
   * A parseable kubeconfig declaring {@code a-tbl-ctx} pointed at
   * {@code clusterA}, with the {@code MARKER-a} canary in the user token so
   * response bodies can be scanned for credential material.
   * {@code insecure-skip-tls-verify} keeps the client build free of
   * certificate decoding.
   */
  private static String kubeconfig(String marker, String serverUrl, String... contexts) {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(serverUrl).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
    }
    doc.append("users:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: ").append(marker).append("-secret-token\n");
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

  private static void pod(
      KubernetesClient client, String name, Map<String, String> labels, OwnerReference owner) {
    client
        .pods()
        .inNamespace(NS)
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(NS)
                .withLabels(labels)
                .withOwnerReferences(owner)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .endSpec()
                .build())
        .create();
  }

  private static OwnerReference ownerRef() {
    return new OwnerReferenceBuilder()
        .withApiVersion("apps/v1")
        .withKind("ReplicaSet")
        .withName("web-rs")
        .withUid(OWNER_UID)
        .build();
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

  /**
   * {@code path} may carry an already-encoded query; {@link URI} bypasses
   * the template encoder, which would otherwise double-encode {@code %20}.
   */
  private ResponseEntity<String> request(
      HttpHeaders headers, HttpMethod method, String path, Object body) {
    return restTemplate.exchange(
        URI.create(api(path)), method, new HttpEntity<>(body, headers), String.class);
  }

  private ResponseEntity<String> table(HttpHeaders headers, String context, String query) {
    return request(
        headers,
        HttpMethod.GET,
        "/api/clusters/" + context + "/kinds/pods/table" + (query == null ? "" : "?" + query),
        null);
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

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  // ---------------------------------------------------------------- helpers

  private static Set<String> rowNames(String body) throws Exception {
    return StreamSupport.stream(MAPPER.readTree(body).get("rows").spliterator(), false)
        .map(r -> r.get("name").asString())
        .collect(Collectors.toSet());
  }

  /** Polls until the filtered table for {@code headers} holds exactly {@code expected}. */
  private void awaitRows(HttpHeaders headers, String context, String query, Set<String> expected) {
    await(
        "rows " + expected + " on " + context + " for ?" + query,
        Duration.ofSeconds(15),
        () -> {
          ResponseEntity<String> response = table(headers, context, query);
          if (!response.getStatusCode().is2xxSuccessful() || response.getBody() == null) {
            return false;
          }
          try {
            return rowNames(response.getBody()).equals(expected);
          } catch (Exception e) {
            return false;
          }
        });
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
            "example.com",
            "users:",
            "clusters:");
  }

  private void uploadPodFixture() {
    assertThat(
            upload(userAHeaders(), "a-pods", kubeconfig("MARKER-a", clusterA.url("/"), CTX))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
  }

  // ------------------------------------------------------------- Phase-6 T8

  /**
   * Same-owner leg: A uploads a vault kubeconfig, connects {@code OPEN} on
   * {@code a-tbl-ctx}, and reads the table through the new params —
   * {@code 200} carrying exactly the filtered row set. The params AND
   * together and compose with {@code namespace}; all remain the pre-existing
   * GET route under the owner's own session.
   */
  @Test
  void same_owner_reads_own_filtered_table() throws Exception {
    HttpHeaders a = userAHeaders();
    uploadPodFixture();
    connectAndTrack(a, CTX, "OPEN");

    awaitRows(a, CTX, null, Set.of("web-1", "web-2", "db-1"));

    ResponseEntity<String> bySelector = table(a, CTX, "selector=app=web");
    assertThat(bySelector.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode model = MAPPER.readTree(bySelector.getBody());
    assertThat(model.get("context").asString()).isEqualTo(CTX);
    assertThat(model.get("kind").asString()).isEqualTo("pods");
    assertThat(rowNames(bySelector.getBody()))
        .containsExactlyInAnyOrder("web-1", "web-2");
    assertNoCredentialMaterial("A's selector-filtered table", bySelector.getBody());

    ResponseEntity<String> byOwner = table(a, CTX, "owner=" + OWNER_UID);
    assertThat(byOwner.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(rowNames(byOwner.getBody()))
        .containsExactlyInAnyOrder("web-1", "web-2");
    assertNoCredentialMaterial("A's owner-filtered table", byOwner.getBody());

    awaitRows(a, CTX, "namespace=" + NS + "&owner=" + OWNER_UID + "&selector=app=web", WEB_PODS);
    assertThat(table(a, CTX, "owner=none").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(rowNames(table(a, CTX, "owner=none").getBody()))
        .as("a uid that owns nothing is a 200 + empty rows")
        .isEmpty();
  }

  /**
   * Cross-owner leg: A's context is invisible to B — invisible == unknown.
   * B's filtered GETs on {@code a-tbl-ctx} answer the flat {@code 404} the
   * visibility interceptor produces, byte-for-byte the same verdict a
   * truly-unknown context gets — existence is not leaked through the new
   * params. Mutating verbs get the uniform method mismatch (no handler
   * exists), identical to the ghost answer — no oracle either way.
   * (The counterfactual was exercised during development: asserting
   * {@code 200} for B's filtered read went red at {@code 404}.)
   */
  @Test
  void cross_owner_filtered_reads_leak_nothing() {
    HttpHeaders a = userAHeaders();
    HttpHeaders b = userBHeaders();
    uploadPodFixture();
    connectAndTrack(a, CTX, "OPEN");

    for (String query :
        new String[] {
          null,
          "selector=app=web",
          "selector=app%20in%20(web,db)",
          "owner=" + OWNER_UID,
          "namespace=" + NS + "&owner=" + OWNER_UID
        }) {
      ResponseEntity<String> denied = table(b, CTX, query);
      assertThat(denied.getStatusCode())
          .as("B's read of A's table?%s is a flat 404 — invisible == unknown", query)
          .isEqualTo(HttpStatus.NOT_FOUND);
      ResponseEntity<String> ghost = table(b, "ghost-ctx", query);
      assertThat(ghost.getStatusCode())
          .as("a truly-unknown context answers identically for ?%s — no existence oracle",
              query)
          .isEqualTo(denied.getStatusCode());
      assertNoCredentialMaterial("B's 404 on table?" + query, denied.getBody());
      // The denial carries B's own requested path only — nothing of A's
      // vault contents, context payload, or credential markers.
      assertThat(denied.getBody() == null ? "" : denied.getBody())
          .doesNotContain("MARKER-a", "a-pods");
    }

    // Mutating verbs: a ghost and an invisible-but-live context answer
    // identically (the method mismatch fires before either interceptor).
    for (HttpMethod method :
        List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
      ResponseEntity<String> onA =
          request(b, method, "/api/clusters/" + CTX + "/kinds/pods/table?selector=app=web",
              Map.of());
      ResponseEntity<String> onGhost =
          request(b, method, "/api/clusters/ghost-ctx/kinds/pods/table?selector=app=web",
              Map.of());
      assertThat(onA.getStatusCode())
          .as("%s on A's context answers exactly the ghost-context verdict (%s)",
              method, onGhost.getStatusCode())
          .isEqualTo(onGhost.getStatusCode())
          .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
      assertNoCredentialMaterial("B's " + method + " verdict", onA.getBody());
    }

    // A's own reads are untouched by B's probes.
    assertThat(table(a, CTX, "selector=app=web").getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  /**
   * Every filtered table surface requires an authenticated principal under
   * hosted — the security filter answers {@code 401} on the safe reads and
   * {@code 403} on mutating verbs before any controller or interceptor
   * runs, filter params or none.
   */
  @Test
  void unauthenticated_filtered_table_requests_are_denied() {
    for (String query :
        new String[] {null, "selector=app=web", "owner=" + OWNER_UID}) {
      ResponseEntity<String> denied = table(null, CTX, query);
      assertThat(denied.getStatusCode())
          .as("GET table?%s must require authentication", query)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
      assertNoCredentialMaterial("unauth GET table?" + query, denied.getBody());
    }

    // Mutating verbs are denied at the security layer as 403 — they never
    // reach the point where a 405 method-mismatch could exist.
    for (HttpMethod method :
        List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
      ResponseEntity<String> denied =
          request(null, method,
              "/api/clusters/" + CTX + "/kinds/pods/table?selector=app=web", Map.of());
      assertThat(denied.getStatusCode())
          .as("%s table must be denied to anonymous callers", method)
          .isEqualTo(HttpStatus.FORBIDDEN);
      assertNoCredentialMaterial("unauth " + method + " table", denied.getBody());
    }
  }

  /**
   * Malformed params keep their verdicts under hosted: the owner gets the
   * {@code 400} the selector grammar produces (never {@code 500}); a
   * non-owner still gets {@code 404} — {@link ClusterAuthorizationInterceptor}
   * runs before the controller parses params, so a 400-able context is not
   * distinguishable from a ghost; an anonymous caller gets {@code 401}.
   * The {@code 400} exists only inside the owner's trust boundary.
   */
  @Test
  void malformed_params_keep_their_verdicts_under_hosted() {
    HttpHeaders a = userAHeaders();
    HttpHeaders b = userBHeaders();
    uploadPodFixture();
    connectAndTrack(a, CTX, "OPEN");

    for (String query : new String[] {"selector==bad", "selector=app%20in%20("}) {
      ResponseEntity<String> ownerVerdict = table(a, CTX, query);
      assertThat(ownerVerdict.getStatusCode())
          .as("the owner's malformed ?%s -> 400, not 500", query)
          .isEqualTo(HttpStatus.BAD_REQUEST);
      assertNoCredentialMaterial("owner 400 on ?" + query, ownerVerdict.getBody());

      for (String ctx : new String[] {CTX, "ghost-ctx"}) {
        ResponseEntity<String> denied = table(b, ctx, query);
        assertThat(denied.getStatusCode())
            .as("B's malformed ?%s on %s -> flat 404 (visibility precedes parsing)", query, ctx)
            .isEqualTo(HttpStatus.NOT_FOUND);
      }
      assertThat(table(null, CTX, query).getStatusCode())
          .as("anonymous malformed ?%s -> 401", query)
          .isEqualTo(HttpStatus.UNAUTHORIZED);
    }
  }

  /**
   * The dedicated credential-material sweep: with a marker-laden vault
   * fixture live, every filtered table body — and the cross-owner and
   * unauthenticated error bodies alike — carries row cells only (registry
   * columns over pod metadata). No kubeconfig bytes, no credential
   * stanzas, no vault fields.
   */
  @Test
  void filtered_table_bodies_carry_no_credential_material() throws Exception {
    HttpHeaders a = userAHeaders();
    uploadPodFixture();
    connectAndTrack(a, CTX, "OPEN");
    awaitRows(a, CTX, null, Set.of("web-1", "web-2", "db-1"));

    for (String query :
        new String[] {
          null, "selector=app=web", "owner=" + OWNER_UID, "owner=none", "selector==bad"
        }) {
      ResponseEntity<String> response = table(a, CTX, query);
      assertNoCredentialMaterial("A's table?" + query, response.getBody());
    }

    // The TableModel shape — exactly {context, kind, columns, rows}; each
    // row only the normalized identity + cells + the row-metadata fields
    // (labels, ownerUids — whitelisted matching metadata, no credential-
    // shaped field can ride along).
    JsonNode model = MAPPER.readTree(table(a, CTX, "selector=app=web").getBody());
    List<String> fields = new ArrayList<>();
    model.propertyNames().forEach(fields::add);
    assertThat(fields).containsExactlyInAnyOrder("context", "kind", "columns", "rows");
    assertThat(model.get("rows"))
        .as("shape sweep must see at least one row — a vacuous loop proves nothing")
        .isNotEmpty();
    for (JsonNode row : model.get("rows")) {
      List<String> rowFields = new ArrayList<>();
      row.propertyNames().forEach(rowFields::add);
      assertThat(rowFields)
          .containsExactlyInAnyOrder(
              "context", "namespace", "name", "uid", "cells", "labels", "ownerUids");
    }

    // Error bodies are metadata only.
    ResponseEntity<String> denied = table(userBHeaders(), CTX, "selector=app=web");
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertNoCredentialMaterial("cross-owner 404", denied.getBody());
    assertNoCredentialMaterial(
        "unauthenticated 401", table(null, CTX, "selector=app=web").getBody());
  }
}
