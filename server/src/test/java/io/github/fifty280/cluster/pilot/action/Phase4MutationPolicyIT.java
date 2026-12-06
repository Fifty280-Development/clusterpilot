package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.model.ClusterConnection;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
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
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-309 — the phase-4 close-out mirror of {@code Phase3MutationPolicyIT}
 * (REQ-210.1): an enumerated matrix proving every REST endpoint phase 4
 * added under local mode inherits the existing mutation-policy semantics —
 * no production code changes.
 *
 * <p><b>Endpoints under test</b> (the whole phase-4 local surface):
 *
 * <ul>
 *   <li>{@code GET /api/kubeconfigs/saved} — per-owner saved-entry listing;
 *   <li>{@code POST /api/kubeconfigs/saved} (multipart {@code name} +
 *       {@code file}) — store write: 201, invalid upload → 400, taken name
 *       → 409;
 *   <li>{@code DELETE /api/kubeconfigs/saved/{name}} — store write: 204,
 *       miss → 404;
 *   <li>{@code POST /api/clusters/{ctx}/connect} — the only phase-4 leg that
 *       reaches a cluster: a saved kubeconfig's contexts merge into
 *       {@code FileSystemCredentialSource} (REQ-305.2) and become
 *       connectable, and the session they create is gated exactly like an
 *       ambient one ({@code MutationPolicyInterceptor}/
 *       {@code ProtectedContextGuard}).
 * </ul>
 *
 * <p><b>Policy contract asserted verbatim.</b> Saved-kubeconfig writes are
 * per-owner app state, not cluster mutations — the same adjudication
 * REQ-210.1 recorded for the saved port-forward store (see
 * {@code Phase3MutationPolicyIT}'s divergence note). These routes also sit
 * outside {@code /api/clusters/**}, so {@code MutationPolicyInterceptor}
 * never fires on them: POST/DELETE succeed under every live protection
 * level, grant header or none. The boundary is proven end to end by
 * {@link #connect_from_a_saved_kubeconfig_remains_policy_gated}: an ungated
 * store write can mint a connectable context, but the session the connect
 * creates still enforces read-only/locked verdicts — no mutation bypass —
 * while the write itself opens no session and its delete kills none.
 *
 * <p><b>Wiring.</b> Unlike phase 3's stubbed {@code CredentialSource}, this
 * suite keeps the real {@code FileSystemCredentialSource} +
 * {@code FileSavedKubeconfigStore} pair: {@code clusterpilot.kubeconfig-path}
 * points at a generated ambient file (ro/locked/open → the mock API server)
 * and {@code clusterpilot.kubeconfigs-path} at a throwaway store dir, so the
 * REST → store → credential-merge → connect chain runs on production
 * wiring. Fixture kubeconfigs embed {@code MARKER-…} tokens and
 * certificate/key stanzas so every response body can be scanned for
 * credential material.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class Phase4MutationPolicyIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  private static final List<String> CONTEXTS = List.of("ro", "locked", "open");

  private static KubernetesMockServer cluster;
  private static KubernetesClient admin;
  private static Path ambientFile;
  private static Path storeDir;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    admin = cluster.createClient();
  }

  @AfterAll
  static void stopCluster() {
    admin.close();
    shutdownQuietly(cluster);
  }

  @DynamicPropertySource
  static void storePaths(DynamicPropertyRegistry registry) throws IOException {
    // Keep the store and the ambient kubeconfig out of the developer's real
    // ~/.kube and ~/.clusterpilot (the test-local yml pins both at /nonexistent).
    Path fixture = Files.createTempDirectory("phase4-policy-it");
    ambientFile = fixture.resolve("ambient.yaml");
    storeDir = fixture.resolve("saved");
    registry.add("clusterpilot.kubeconfig-path", ambientFile::toString);
    registry.add("clusterpilot.kubeconfigs-path", storeDir::toString);
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  @BeforeEach
  void connectAll() throws IOException {
    // The ambient file is (re)written before every connect so the merge
    // never reads a stale document; the store dir is wiped so saved entries
    // are per-test.
    Files.writeString(ambientFile, ambientKubeconfig());
    cleanStore();
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
  }

  @AfterEach
  void disconnectAll() {
    for (ClusterConnection conn : connections.connections()) {
      try {
        connections.disconnect(conn.context());
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
  }

  private static void cleanStore() throws IOException {
    if (!Files.isDirectory(storeDir)) {
      return;
    }
    try (Stream<Path> files = Files.list(storeDir)) {
      for (Path file : files.toList()) {
        Files.deleteIfExists(file);
      }
    }
  }

  // ---------------------------------------------------------------- fixtures

  /** Three ambient contexts — ro/locked/open — all pointing at the mock API server. */
  private static String ambientKubeconfig() {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : CONTEXTS) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(cluster.url("/")).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
    }
    doc.append("users:\n");
    for (String ctx : CONTEXTS) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: ").append(ctx).append("-token\n");
    }
    doc.append("contexts:\n");
    for (String ctx : CONTEXTS) {
      doc.append("- name: ").append(ctx).append('\n')
          .append("  context:\n")
          .append("    cluster: ").append(ctx).append("-cluster\n")
          .append("    user: ").append(ctx).append("-user\n");
    }
    doc.append("current-context: open\n");
    return doc.toString();
  }

  /**
   * A parseable kubeconfig declaring one context per {@code contexts} name,
   * all pointed at {@code serverUrl}. {@code marker} is embedded in the user
   * token — and, for {@code fullCredentials} fixtures, in
   * {@code certificate-authority-data}/{@code client-key-data}/
   * {@code client-certificate-data} stanzas — so response bodies can be
   * scanned for credential material. Connectable fixtures pass {@code
   * false} ({@code insecure-skip-tls-verify} keeps the client build free of
   * certificate decoding).
   */
  private static String kubeconfig(
      String marker, String serverUrl, boolean fullCredentials, String... contexts) {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : contexts) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(serverUrl).append('\n');
      if (fullCredentials) {
        doc.append("    certificate-authority-data: ").append(marker).append("-ca\n");
      } else {
        doc.append("    insecure-skip-tls-verify: true\n");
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

  /** A kubeconfig document that parses but declares zero contexts. */
  private static final String NO_CONTEXT_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: orphaned-cluster
        cluster:
          server: https://MARKER-noctx.example.com:6443
      users:
      - name: orphaned-user
        user:
          token: MARKER-noctx-secret-token
      contexts: []
      """;

  private static void configMap(String namespace, String name) {
    admin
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

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<String> upload(String name, String kubeconfig) {
    return upload(name, kubeconfig, null);
  }

  private ResponseEntity<String> upload(String name, String kubeconfig, String grant) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    if (grant != null) {
      multipart.set(GRANT_HEADER, grant);
    }
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    return restTemplate.postForEntity(
        api("/api/kubeconfigs/saved"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> listSaved() {
    return restTemplate.exchange(
        api("/api/kubeconfigs/saved"), HttpMethod.GET, null, String.class);
  }

  private ResponseEntity<String> deleteSaved(String name, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api("/api/kubeconfigs/saved/" + name),
        HttpMethod.DELETE,
        new HttpEntity<>(headers),
        String.class);
  }

  private ResponseEntity<String> connect(String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/connect"),
        HttpMethod.POST,
        body == null ? null : new HttpEntity<>(body),
        String.class);
  }

  private String unlock(String context) throws Exception {
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/unlock"),
            HttpMethod.POST,
            null,
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    String grant = MAPPER.readTree(response.getBody()).get("grant").asString();
    assertThat(grant).isNotBlank();
    return grant;
  }

  /**
   * The probe mutation: an action delete under {@code /api/clusters/{ctx}/}
   * — always inside {@code MutationPolicyInterceptor}'s path scope, always
   * a mutating method.
   */
  private ResponseEntity<String> deleteConfigMap(String context, String name, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/kinds/configmaps/ns/" + name + "/delete"),
        HttpMethod.POST,
        new HttpEntity<>(Map.of(), headers),
        String.class);
  }

  private ResponseEntity<String> connectionsList() {
    return restTemplate.exchange(api("/api/clusters"), HttpMethod.GET, null, String.class);
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static void assertPolicyDenied(
      ResponseEntity<String> response, String context, String code) throws Exception {
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    JsonNode body = MAPPER.readTree(response.getBody());
    assertThat(body.get("error").asString()).isEqualTo("mutation_denied");
    assertThat(body.get("code").asString()).isEqualTo(code);
    assertThat(body.get("context").asString()).isEqualTo(context);
    assertThat(body.get("protection").asString())
        .isEqualTo("read_only".equals(code) ? "READ_ONLY" : "PROTECTED");
  }

  /**
   * The saved-endpoint bodies must never carry kubeconfig material —
   * credential markers, credential YAML field names, kubeconfig document
   * structure, or vault bookkeeping. Server URLs are advertised by
   * {@code ContextInfo} deliberately (they tell the user where a context
   * points), so context/connection listings are scanned by {@link
   * #assertNoCredentialFields} instead.
   */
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
            "example.com",
            "users:",
            "clusters:");
  }

  /**
   * The looser scan for surfaces that legitimately advertise cluster
   * {@code server} URLs ({@code /api/contexts}, connect responses): no
   * credential fields or tokens — but a {@code server} URL is expected
   * content, not a leak.
   */
  private static void assertNoCredentialFields(String description, String body) {
    if (body == null) {
      return;
    }
    assertThat(body)
        .as("%s must carry no credential fields", description)
        .doesNotContain(
            "secret-token",
            "certificate-authority-data",
            "client-key-data",
            "client-certificate-data",
            "apiVersion");
  }

  // ------------------------------------------------------------- REQ-309

  /**
   * The first matrix row (TDD guidance): the saved listing is a plain read
   * — a flat {@code 200} while read-only, protected-locked, and open
   * sessions all exist. (The leg was red until IMPL-saved-kubeconfigs-rest
   * landed the route; with the seam merged it verifies green.)
   */
  @Test
  void saved_listing_is_a_plain_read() {
    ResponseEntity<String> response = listSaved();
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).isEqualTo("[]");

    // A presented grant changes nothing on a safe method either.
    HttpHeaders headers = new HttpHeaders();
    headers.set(GRANT_HEADER, "any-token");
    ResponseEntity<String> withGrant =
        restTemplate.exchange(
            api("/api/kubeconfigs/saved"),
            HttpMethod.GET,
            new HttpEntity<>(headers),
            String.class);
    assertThat(withGrant.getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  // ---- the app-state write matrix --------------------------------------------

  /**
   * Saved-kubeconfig POST/DELETE are per-owner app state — the REQ-210.1
   * adjudication, identical to the saved port-forward store: live
   * read-only and protected-locked connections do not gate them, and no
   * {@code X-Unlock-Grant} is needed. One POST + one DELETE per leg,
   * named after the protection level, with all three sessions live.
   */
  @Test
  void saved_writes_are_ungated_under_every_protection_level() {
    for (String ctx : CONTEXTS) {
      String name = "save-" + ctx;
      ResponseEntity<String> created =
          upload(name, kubeconfig("MARKER-" + name, "https://MARKER.example.com:6443", true,
              name + "-ctx"));
      assertThat(created.getStatusCode())
          .as("saved POST admitted with a %s connection live (body: %s)", ctx, created.getBody())
          .isEqualTo(HttpStatus.CREATED);
      assertNoCredentialMaterial("saved POST response on " + ctx, created.getBody());

      assertThat(deleteSaved(name, null).getStatusCode())
          .as("saved DELETE admitted with a %s connection live", ctx)
          .isEqualTo(HttpStatus.NO_CONTENT);
    }
    assertThat(listSaved().getBody()).isEqualTo("[]");
  }

  /**
   * A presented grant changes nothing on the app-state routes either —
   * they never consult it (the interceptor never fires outside
   * {@code /api/clusters/**}).
   */
  @Test
  void saved_writes_ignore_the_grant_header() throws Exception {
    String grant = unlock("locked");

    ResponseEntity<String> created =
        upload("grant", kubeconfig("MARKER-grant", "https://MARKER.example.com:6443", true,
            "grant-ctx"), grant);
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertThat(deleteSaved("grant", grant).getStatusCode())
        .isEqualTo(HttpStatus.NO_CONTENT);
  }

  // ---- the app-state / cluster-state boundary --------------------------------

  /**
   * A saved write touches only the store: the saved context appears in the
   * credential listing — attributed to its entry via {@code savedEntry}
   * (the REQ-305.2 merge) — but no session is opened for it. The
   * connection list still holds exactly the three ambient connections.
   */
  @Test
  void saved_write_opens_no_cluster_session() throws Exception {
    ResponseEntity<String> created =
        upload("merge", kubeconfig("MARKER-merge", "https://MARKER-merge.example.com:6443",
            true, "merged-ctx"));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);

    ResponseEntity<String> contexts =
        restTemplate.exchange(api("/api/contexts"), HttpMethod.GET, null, String.class);
    assertThat(contexts.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode merged = null;
    for (JsonNode node : MAPPER.readTree(contexts.getBody())) {
      if ("merged-ctx".equals(node.get("name").asString())) {
        merged = node;
      }
    }
    assertThat(merged)
        .as("the saved context merges into the credential listing")
        .isNotNull();
    assertThat(merged.get("savedEntry").asString()).isEqualTo("merge");
    // clusterServer is advertised by design (it names where the context
    // points) — only credential fields are forbidden here.
    assertNoCredentialFields("contexts listing", contexts.getBody());

    JsonNode conns = MAPPER.readTree(connectionsList().getBody());
    assertThat(conns).hasSize(3);
    for (JsonNode conn : conns) {
      assertThat(conn.get("context").asString()).isIn(CONTEXTS);
    }
  }

  /**
   * The boundary runs both ways: deleting a saved entry removes it from
   * the credential merge but does not kill a live session the entry's
   * context already established — saved CRUD cannot touch cluster state
   * in either direction.
   */
  @Test
  void saved_delete_keeps_the_live_session() throws Exception {
    assertThat(
            upload("keep", kubeconfig("keep", cluster.url("/"), false, "keep-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(connect("keep-ctx", "OPEN").getStatusCode()).isEqualTo(HttpStatus.OK);

    assertThat(deleteSaved("keep", null).getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

    // The entry is gone from the merge…
    ResponseEntity<String> contexts =
        restTemplate.exchange(api("/api/contexts"), HttpMethod.GET, null, String.class);
    assertThat(contexts.getBody()).doesNotContain("keep-ctx");

    // …but the session it already established is untouched cluster state.
    JsonNode conns = MAPPER.readTree(connectionsList().getBody());
    assertThat(conns).hasSize(4);
    boolean keepAlive = false;
    for (JsonNode conn : conns) {
      if ("keep-ctx".equals(conn.get("context").asString())) {
        keepAlive = true;
      }
    }
    assertThat(keepAlive).as("the keep-ctx session survives the saved delete").isTrue();
  }

  // ---- connect is the policy-gated leg ----------------------------------------

  /**
   * The one phase-4 leg that can reach a cluster: a saved kubeconfig's
   * contexts merge into the credential source and become connectable —
   * and the session a connect creates is gated exactly like an ambient
   * one. {@code PROTECTED} denies without a grant and admits with a live
   * unlock grant; {@code READ_ONLY} denies unconditionally; {@code OPEN}
   * admits. The ungated store write creates no mutation bypass.
   */
  @Test
  void connect_from_a_saved_kubeconfig_remains_policy_gated() throws Exception {
    configMap("ns", "cm-locked");
    configMap("ns", "cm-ro");
    configMap("ns", "cm-open");
    assertThat(
            upload(
                    "gated",
                    kubeconfig(
                        "gated",
                        cluster.url("/"),
                        false,
                        "gated-locked",
                        "gated-ro",
                        "gated-open"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    // PROTECTED — denied locked without a grant, admitted with one.
    ResponseEntity<String> locked = connect("gated-locked", "PROTECTED");
    assertThat(locked.getStatusCode())
        .as("connect on the saved context (body: %s)", locked.getBody())
        .isEqualTo(HttpStatus.OK);
    assertNoCredentialFields("connect response", locked.getBody());

    assertPolicyDenied(deleteConfigMap("gated-locked", "cm-locked", null), "gated-locked", "locked");
    assertPolicyDenied(
        deleteConfigMap("gated-locked", "cm-locked", "bogus-grant"), "gated-locked", "locked");

    String grant = unlock("gated-locked");
    ResponseEntity<String> granted = deleteConfigMap("gated-locked", "cm-locked", grant);
    assertThat(granted.getStatusCode())
        .as("mutation admitted under a live grant (body: %s)", granted.getBody())
        .isEqualTo(HttpStatus.OK);

    // READ_ONLY — denied unconditionally; a presented grant cannot unlock it.
    assertThat(connect("gated-ro", "READ_ONLY").getStatusCode()).isEqualTo(HttpStatus.OK);
    assertPolicyDenied(deleteConfigMap("gated-ro", "cm-ro", null), "gated-ro", "read_only");
    assertPolicyDenied(deleteConfigMap("gated-ro", "cm-ro", grant), "gated-ro", "read_only");

    // OPEN — unaffected baseline.
    assertThat(connect("gated-open", null).getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(deleteConfigMap("gated-open", "cm-open", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  // ---- validation statuses ----------------------------------------------------

  /**
   * Malformed uploads are client errors — 400 before anything touches
   * disk — and a taken name conflicts at 409. Error bodies describe the
   * failure; they never echo uploaded content.
   */
  @Test
  void invalid_uploads_are_400_and_duplicates_are_409() {
    for (String content : new String[] {NO_CONTEXT_KUBECONFIG, "not a kubeconfig at all", ""}) {
      ResponseEntity<String> rejected = upload("bad", content);
      assertThat(rejected.getStatusCode())
          .as("content with zero contexts must be rejected")
          .isEqualTo(HttpStatus.BAD_REQUEST);
      assertNoCredentialMaterial("400 body", rejected.getBody());
    }
    assertThat(listSaved().getBody())
        .as("rejected uploads left nothing persisted")
        .isEqualTo("[]");

    assertThat(
            upload("web", kubeconfig("MARKER-web", "https://MARKER.example.com:6443", true,
                "web-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    ResponseEntity<String> conflict =
        upload("web", kubeconfig("MARKER-other", "https://MARKER.example.com:6443", true,
            "other-ctx"));
    assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertNoCredentialMaterial("409 body", conflict.getBody());

    ResponseEntity<String> gone = deleteSaved("web", null);
    assertThat(gone.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    ResponseEntity<String> miss = deleteSaved("web", null);
    assertThat(miss.getStatusCode())
        .as("a second delete is a plain 404 — never an existence oracle")
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertNoCredentialMaterial("404 body", miss.getBody());
  }

  // ---- the surface shape ------------------------------------------------------

  /**
   * The phase-4 surface is exactly collection-read + name-addressed
   * delete: entries are listed, never fetched. {@code GET
   * /api/kubeconfigs/saved/{name}} hits the {@code DELETE /{name}}
   * pattern's method mismatch — a flat 405 that answers identically
   * whether the name exists or not, so it leaks no existence.
   */
  @Test
  void get_single_saved_entry_is_not_a_route() throws Exception {
    assertThat(
            upload("web", kubeconfig("MARKER-web", "https://MARKER.example.com:6443", true,
                "web-ctx"))
                .getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    ResponseEntity<String> existing =
        restTemplate.exchange(
            api("/api/kubeconfigs/saved/web"), HttpMethod.GET, null, String.class);
    assertThat(existing.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
    ResponseEntity<String> ghost =
        restTemplate.exchange(
            api("/api/kubeconfigs/saved/ghost"), HttpMethod.GET, null, String.class);
    assertThat(ghost.getStatusCode())
        .as("existing and ghost names answer identically — no existence oracle")
        .isEqualTo(existing.getStatusCode());
    assertNoCredentialMaterial("unmapped get body", existing.getBody());
  }

  // ---- response-body scan -----------------------------------------------------

  /**
   * Every phase-4 response body is metadata only: upload markers placed in
   * the token, certificate stanzas, and server URL of the fixture must not
   * surface in the POST response, the listing, or any error body.
   */
  @Test
  void response_bodies_carry_no_credential_material() {
    String fixture =
        kubeconfig("MARKER-scan", "https://MARKER-scan.example.com:6443", true, "scan-ctx");

    ResponseEntity<String> created = upload("scan", fixture);
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    assertNoCredentialMaterial("POST response", created.getBody());

    ResponseEntity<String> list = listSaved();
    assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertNoCredentialMaterial("GET listing", list.getBody());

    // Error bodies describe failures — they never echo uploaded content.
    ResponseEntity<String> badName = upload("bad/name", fixture);
    assertThat(badName.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertNoCredentialMaterial("400 body on a name violation", badName.getBody());

    ResponseEntity<String> conflict = upload("scan", fixture);
    assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertNoCredentialMaterial("409 body", conflict.getBody());
  }
}
