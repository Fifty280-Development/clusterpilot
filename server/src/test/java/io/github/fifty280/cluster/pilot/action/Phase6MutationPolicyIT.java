package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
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
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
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
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Phase-6 Task 8 (ConOps §6) — the phase-close mirror of {@code
 * Phase5MutationPolicyIT} (REQ-404) / {@code Phase4MutationPolicyIT}
 * (REQ-309): an enumerated matrix proving the REST surface phase 6 touches
 * preserves the existing mutation-policy and credential-boundary semantics.
 * Test-only; a failing leg becomes a FIX task, not a patch here.
 *
 * <p><b>Surface inventory — phase 6 adds NO new REST routes.</b> That is a
 * deliberate inventory, not an omission: the whole phase-6 server-side REST
 * delta is two optional query params — {@code owner} (ownerReference uid)
 * and {@code selector} (label selector) — on the pre-existing
 * {@code GET /api/clusters/{ctx}/kinds/{kind}/table} route (REQ-004.1).
 * They remain GETs over the informer cache: no new watches, no new mutating
 * surface, no new route leg for the policy matrix to cover.
 *
 * <p><b>Matrix legs asserted.</b>
 *
 * <ul>
 *   <li>Filtered GETs are plain reads: {@code 200} on open,
 *       protected-locked, and read-only connections with no
 *       {@code X-Unlock-Grant}; a presented grant changes nothing on a safe
 *       method.
 *   <li>Malformed params answer {@code 400}, never {@code 500}: the
 *       {@code selector} grammar rejects junk via
 *       {@code SelectorParseException} → the controller's
 *       {@code IllegalArgumentException} handler. {@code owner} has no
 *       grammar — it is an opaque uid literal — so a garbage value is a
 *       legal filter that simply matches nothing ({@code 200}, empty rows);
 *       the leg documents that contract and that it can never 500 either.
 *   <li>No mutating leg was admitted: POST/PUT/PATCH/DELETE on the table
 *       route — filtered or not — answer the uniform {@code 405}
 *       method-mismatch under every protection level. The gate itself is
 *       proven live by the control leg on a real mutating route
 *       ({@link #the_mutation_policy_gate_still_fires_on_real_mutating_routes}).
 *   <li>Filtered table bodies carry zero credential material: row cells are
 *       registry columns over pod metadata — no kubeconfig bytes, tokens,
 *       or marker canaries.
 * </ul>
 *
 * <p><b>Wiring.</b> The real {@code FileSystemCredentialSource} reads a
 * generated ambient kubeconfig whose {@code ro}/{@code locked}/{@code open}
 * contexts all point at one CRUD mock API server; user tokens embed
 * {@code MARKER-…-secret-token} canaries so every response body can be
 * scanned for credential material. The mock holds three fixture pods in
 * namespace {@code fx}: {@code web-1}/{@code web-2} labeled {@code app=web}
 * and owned by uid {@code owner-p6}; {@code db-1} labeled {@code app=db},
 * unowned.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class Phase6MutationPolicyIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  /** Ambient contexts on {@link #cluster} — every protection level. */
  private static final List<String> POLICY_CONTEXTS = List.of("ro", "locked", "open");

  private static final String NS = "fx";
  private static final String OWNER_UID = "owner-p6";
  private static final Set<String> WEB_PODS = Set.of("web-1", "web-2");

  private static KubernetesMockServer cluster;
  private static KubernetesClient admin;

  private static Path ambientFile;
  private static Path storeDir;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    admin = cluster.createClient();
    pod(admin, "web-1", Map.of("app", "web"), ownerRef());
    pod(admin, "web-2", Map.of("app", "web"), ownerRef());
    pod(admin, "db-1", Map.of("app", "db"), null);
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
    Path fixture = Files.createTempDirectory("phase6-policy-it");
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
    // The ambient file is (re)written before every connect so the credential
    // source never reads a stale document.
    Files.writeString(ambientFile, ambientKubeconfig());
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

  // ---------------------------------------------------------------- fixtures

  /** Ambient contexts {@code ro}/{@code locked}/{@code open} on {@link #cluster}. */
  private static String ambientKubeconfig() {
    StringBuilder doc = new StringBuilder("apiVersion: v1\nkind: Config\nclusters:\n");
    for (String ctx : POLICY_CONTEXTS) {
      doc.append("- name: ").append(ctx).append("-cluster\n")
          .append("  cluster:\n")
          .append("    server: ").append(cluster.url("/")).append('\n')
          .append("    insecure-skip-tls-verify: true\n");
    }
    doc.append("users:\n");
    for (String ctx : POLICY_CONTEXTS) {
      doc.append("- name: ").append(ctx).append("-user\n")
          .append("  user:\n")
          .append("    token: MARKER-").append(ctx).append("-secret-token\n");
    }
    doc.append("contexts:\n");
    for (String ctx : POLICY_CONTEXTS) {
      doc.append("- name: ").append(ctx).append('\n')
          .append("  context:\n")
          .append("    cluster: ").append(ctx).append("-cluster\n")
          .append("    user: ").append(ctx).append("-user\n");
    }
    doc.append("current-context: open\n");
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

  private static void configMap(String name) {
    admin
        .configMaps()
        .inNamespace("ns")
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace("ns")
                .endMetadata()
                .addToData("k", "v")
                .build())
        .createOr(NonDeletingOperation::patch);
  }

  // ------------------------------------------------------------- api calls

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  /**
   * Raw GET on the table route — caller asserts the status. {@code query} is
   * appended already URL-encoded; {@link URI} bypasses the template encoder,
   * which would otherwise double-encode {@code %20}.
   */
  private ResponseEntity<String> table(String context, String query) {
    return table(context, query, null);
  }

  private ResponseEntity<String> table(String context, String query, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    String path =
        "/api/clusters/" + context + "/kinds/pods/table" + (query == null ? "" : "?" + query);
    return restTemplate.exchange(
        URI.create(api(path)), HttpMethod.GET, new HttpEntity<>(headers), String.class);
  }

  private ResponseEntity<String> mutate(HttpMethod method, String context, String query) {
    String path =
        "/api/clusters/" + context + "/kinds/pods/table" + (query == null ? "" : "?" + query);
    return restTemplate.exchange(
        URI.create(api(path)), method, new HttpEntity<>(Map.of()), String.class);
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

  /** The probe mutation on a mapped mutating route — the policy-gate control. */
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

  // ---------------------------------------------------------------- helpers

  private static Set<String> rowNames(String body) throws Exception {
    return StreamSupport.stream(MAPPER.readTree(body).get("rows").spliterator(), false)
        .map(r -> r.get("name").asString())
        .collect(Collectors.toSet());
  }

  /** Polls until the filtered table on {@code ctx} holds exactly {@code expected}. */
  private void awaitRows(String ctx, String query, Set<String> expected) {
    await(
        "rows " + expected + " on " + ctx + " for ?" + query,
        Duration.ofSeconds(15),
        () -> {
          ResponseEntity<String> response = table(ctx, query);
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

  /**
   * The credential-material contract for every table response: row cells are
   * registry columns over object metadata — no kubeconfig bytes, tokens,
   * credential field names, or {@code MARKER} canaries from the ambient
   * kubeconfig's user tokens.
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

  // ------------------------------------------------------------- Phase-6 T8

  /**
   * The first matrix row (TDD guidance): a filtered table GET is a plain
   * read — {@code 200} carrying the filtered row set on every protection
   * level with no {@code X-Unlock-Grant}. {@code owner} and {@code
   * selector} are read-side predicates over the informer cache; the
   * mutation gate never enters the picture on a safe method.
   */
  @Test
  void filtered_table_reads_need_no_grant_on_any_protection_level() throws Exception {
    for (String ctx : POLICY_CONTEXTS) {
      awaitRows(ctx, "selector=app=web", WEB_PODS);
      awaitRows(ctx, "owner=" + OWNER_UID, WEB_PODS);

      ResponseEntity<String> bySelector = table(ctx, "selector=app=web");
      assertThat(bySelector.getStatusCode())
          .as("GET table?selector=app=web on a %s connection (body: %s)",
              ctx, bySelector.getBody())
          .isEqualTo(HttpStatus.OK);
      JsonNode model = MAPPER.readTree(bySelector.getBody());
      assertThat(model.get("context").asString()).isEqualTo(ctx);
      assertThat(model.get("kind").asString()).isEqualTo("pods");
      assertThat(rowNames(bySelector.getBody()))
          .as("selector=app=web filters to the two owned web pods on %s", ctx)
          .containsExactlyInAnyOrder("web-1", "web-2");
      assertNoCredentialMaterial("selector-filtered table on " + ctx, bySelector.getBody());

      ResponseEntity<String> byOwner = table(ctx, "owner=" + OWNER_UID);
      assertThat(byOwner.getStatusCode()).isEqualTo(HttpStatus.OK);
      assertThat(rowNames(byOwner.getBody()))
          .as("owner=%s filters to the children only on %s", OWNER_UID, ctx)
          .containsExactlyInAnyOrder("web-1", "web-2");
      assertNoCredentialMaterial("owner-filtered table on " + ctx, byOwner.getBody());

      // The params AND together and compose with the pre-existing namespace
      // param — all still plain reads on every protection level.
      awaitRows(
          ctx,
          "namespace=" + NS + "&owner=" + OWNER_UID + "&selector=app%20in%20(web,db)",
          WEB_PODS);
    }

    // A presented grant changes nothing on a safe method — the filtered
    // reads never consult it.
    assertThat(table("locked", "selector=app=web", "any-token").getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /**
   * Malformed params answer {@code 400}, never {@code 500}, on every
   * protection level: an unparseable {@code selector} throws
   * {@code SelectorParseException} → the controller's
   * {@code IllegalArgumentException} handler. The 400 body carries the
   * parse message — never credential material or a stack trace.
   *
   * <p>{@code owner} has no grammar: it is an opaque uid literal matched
   * against {@code metadata.ownerReferences}, so a garbage value is a
   * legal filter that matches nothing — {@code 200} with empty rows, the
   * same verdict a well-formed-but-absent uid gets. That leg is asserted
   * too: "malformed" owner input degrades to no-match, never to 500.
   */
  @Test
  void malformed_filter_params_are_400_never_500() throws Exception {
    for (String ctx : POLICY_CONTEXTS) {
      for (String query :
          new String[] {
            "selector==bad",         // leading '=', no key
            "selector=app%20in%20(", // unterminated value list
            "selector=app%20web",    // space-separated junk
            "selector=app=web,,app=db" // empty requirement inside the AND list
          }) {
        ResponseEntity<String> response = table(ctx, query);
        assertThat(response.getStatusCode())
            .as("GET table?%s on %s -> 400, not 500", query, ctx)
            .isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody())
            .as("400 body carries the parse error for ?%s on %s", query, ctx)
            .isNotBlank();
        assertNoCredentialMaterial("400 on " + ctx + " for ?" + query, response.getBody());
      }

      // owner has no malformed form — any literal is a uid filter; an
      // unmatched one answers 200 + empty rows, exactly like a real uid
      // that owns nothing. Never a 500.
      awaitRows(ctx, "selector=app=web", WEB_PODS); // informer warm before empty legs
      for (String query :
          new String[] {"owner=not!a!uid", "owner=%25%25", "owner=none"}) {
        ResponseEntity<String> response = table(ctx, query);
        assertThat(response.getStatusCode())
            .as("GET table?%s on %s -> 200 empty (owner is an opaque uid literal)",
                query, ctx)
            .isEqualTo(HttpStatus.OK);
        assertThat(rowNames(response.getBody()))
            .as("?%s matches nothing on %s", query, ctx)
            .isEmpty();
      }
    }
  }

  /**
   * No mutating leg was admitted on the table route: POST/PUT/PATCH/DELETE —
   * plain and carrying the new filter params — answer the uniform {@code
   * 405} method mismatch: the handler lookup throws {@code
   * HttpRequestMethodNotSupportedException} before {@link
   * MutationPolicyInterceptor} can even run, so the verdict is identical
   * under every protection level. (The counterfactual was exercised during
   * development: asserting {@code 200} for POST went red at {@code 405}.)
   */
  @Test
  void mutating_verbs_have_no_route_leg_on_the_table_route() {
    for (String ctx : POLICY_CONTEXTS) {
      for (String query : new String[] {null, "selector=app=web", "owner=" + OWNER_UID}) {
        for (HttpMethod method :
            List.of(HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
          ResponseEntity<String> denied = mutate(method, ctx, query);
          assertThat(denied.getStatusCode())
              .as("%s table?%s on %s answers the uniform 405 — no mutating leg exists",
                  method, query, ctx)
              .isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
          assertNoCredentialMaterial(
              method + " table?" + query + " on " + ctx, denied.getBody());
        }
      }
    }
  }

  /**
   * The negative control proving the gate is real: the same interceptor
   * path scope still denies a real mutating route — {@code read_only} on
   * {@code ro}, {@code locked} on {@code locked} without a grant, granted
   * on {@code locked} with a live unlock, admitted on {@code open}. The
   * 405 legs above are a method-mismatch verdict, not evidence of an
   * absent gate — this leg proves the denial machinery itself is live.
   */
  @Test
  void the_mutation_policy_gate_still_fires_on_real_mutating_routes() throws Exception {
    configMap("cm-ro");
    configMap("cm-locked");
    configMap("cm-open");

    ResponseEntity<String> denied = deleteConfigMap("ro", "cm-ro", null);
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("read_only");
    assertNoCredentialMaterial("read_only denial", denied.getBody());

    denied = deleteConfigMap("locked", "cm-locked", null);
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody()).contains("mutation_denied").contains("locked");

    String grant = unlock("locked");
    assertThat(deleteConfigMap("locked", "cm-locked", grant).getStatusCode())
        .isEqualTo(HttpStatus.OK);
    assertThat(deleteConfigMap("open", "cm-open", null).getStatusCode())
        .isEqualTo(HttpStatus.OK);
  }

  /** An unknown context is a flat {@code 404} — the inherited contract. */
  @Test
  void unknown_context_is_a_flat_404() {
    for (String query :
        new String[] {null, "selector=app=web", "owner=" + OWNER_UID, "selector==bad"}) {
      ResponseEntity<String> miss = table("ghost", query);
      assertThat(miss.getStatusCode())
          .as("GET table?%s on a ghost context is the flat 404", query)
          .isEqualTo(HttpStatus.NOT_FOUND);
      assertNoCredentialMaterial("404 on table?" + query, miss.getBody());
    }
  }

  /**
   * The sweep: every filtered table body this suite produces — selector,
   * owner, composed, empty-match — carries row cells only (registry
   * columns over pod metadata). No kubeconfig bytes, credential stanzas,
   * or {@code MARKER} canaries from the ambient file's user tokens.
   */
  @Test
  void filtered_table_bodies_carry_no_credential_material() {
    for (String ctx : POLICY_CONTEXTS) {
      awaitRows(ctx, null, Set.of("web-1", "web-2", "db-1"));
      for (String query :
          new String[] {
            null,
            "selector=app=web",
            "selector=app%20in%20(web,db)",
            "owner=" + OWNER_UID,
            "namespace=" + NS + "&owner=" + OWNER_UID + "&selector=app=web"
          }) {
        ResponseEntity<String> response = table(ctx, query);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertNoCredentialMaterial("table?" + query + " on " + ctx, response.getBody());
      }
    }

    // Error bodies are metadata only — never credential material.
    assertNoCredentialMaterial(
        "405 body", mutate(HttpMethod.POST, "open", "selector=app=web").getBody());
    assertNoCredentialMaterial("404 body", table("ghost", "selector=app=web").getBody());
    assertNoCredentialMaterial("400 body", table("open", "selector==bad").getBody());
  }
}
