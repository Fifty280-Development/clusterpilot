package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * Phase-6 Task 1 (ConOps §4) — the table endpoint's optional filter params:
 * {@code GET /api/clusters/{ctx}/kinds/{kind}/table?owner=<uid>&selector=<expr>}
 * applied server-side over the informer cache; malformed params → 400.
 *
 * <p>Fixtures (created once in the shared mock's CRUD store):
 * <ul>
 *   <li>{@code web-1}, {@code web-2} — labeled {@code app=web}, owned by uid
 *       {@code owner-rs} (as ReplicaSet {@code web-rs} would own them).
 *   <li>{@code db-1} — labeled {@code app=db}, unowned.
 * </ul>
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class TableFilterIT {

  private static final String NS = "fx";
  private static final String OWNER_UID = "owner-rs";

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    try (KubernetesClient admin = cluster.createClient()) {
      pod(admin, "web-1", Map.of("app", "web"), ownerRef());
      pod(admin, "web-2", Map.of("app", "web"), ownerRef());
      pod(admin, "db-1", Map.of("app", "db"), null);
      pod(admin, "unlabeled", null, null);
    }
  }

  private static void pod(
      KubernetesClient admin, String name, Map<String, String> labels, OwnerReference owner) {
    admin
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

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return List.of(new ContextInfo("ctx", cluster.url("/"), true));
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return "ctx".equals(contextName)
              ? Optional.of(
                  kubeconfigYaml("ctx", cluster.url("/")).getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;

  @BeforeEach
  void connectCluster() {
    rest.postForEntity(url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    // The informer must have delivered all four fixture pods before any
    // filtered assertion is meaningful (filtered-empty legs especially).
    awaitRows(null, Set.of("web-1", "web-2", "db-1", "unlabeled"));
  }

  @AfterEach
  void tearDown() {
    try {
      rest.postForEntity(url("/api/clusters/ctx/disconnect"), null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  /**
   * Raw GET — caller asserts the status. The query is appended already
   * URL-encoded; {@link java.net.URI} bypasses the template encoder, which
   * would otherwise double-encode {@code %20}.
   */
  private ResponseEntity<JsonNode> get(String query) {
    return rest.getForEntity(uri(query), JsonNode.class);
  }

  /** GET reading the body as text — for malformed legs whose 400 body is a plain message. */
  private ResponseEntity<String> getRaw(String query) {
    return rest.getForEntity(uri(query), String.class);
  }

  private java.net.URI uri(String query) {
    String path = "/api/clusters/ctx/kinds/pods/table" + (query == null ? "" : "?" + query);
    return java.net.URI.create(url(path));
  }

  private JsonNode table(String query) {
    ResponseEntity<JsonNode> response = get(query);
    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET table?%s -> 2xx (body: %s)", query, response.getBody())
        .isTrue();
    return response.getBody();
  }

  private static Set<String> rowNames(JsonNode model) {
    return StreamSupport.stream(model.get("rows").spliterator(), false)
        .map(r -> r.get("name").asString())
        .collect(Collectors.toSet());
  }

  /** Polls until the filtered table holds exactly {@code expected} row names. */
  private JsonNode awaitRows(String query, Set<String> expected) {
    JsonNode[] model = new JsonNode[1];
    await(
        "rows " + expected + " for ?" + query,
        Duration.ofSeconds(15),
        () -> {
          model[0] = table(query);
          return rowNames(model[0]).equals(expected);
        });
    return model[0];
  }

  // ------------------------------------------------------------------ tests

  @Test
  void selector_equality_filters_rows() {
    assertThat(rowNames(awaitRows("selector=app=web", Set.of("web-1", "web-2"))))
        .containsExactlyInAnyOrder("web-1", "web-2");
  }

  @Test
  void selector_set_based_filters_rows() {
    assertThat(rowNames(awaitRows("selector=app%20in%20(web,db)", Set.of("web-1", "web-2", "db-1"))))
        .containsExactlyInAnyOrder("web-1", "web-2", "db-1");
  }

  @Test
  void selector_negation_filters_rows() {
    assertThat(rowNames(awaitRows("selector=app!=web", Set.of("db-1", "unlabeled"))))
        .containsExactlyInAnyOrder("db-1", "unlabeled");
  }

  @Test
  void owner_uid_filters_rows() {
    assertThat(rowNames(awaitRows("owner=" + OWNER_UID, Set.of("web-1", "web-2"))))
        .containsExactlyInAnyOrder("web-1", "web-2");
  }

  @Test
  void owner_with_no_match_returns_empty_table() {
    JsonNode model = table("owner=none");
    assertThat(model.get("rows")).isEmpty();
    assertThat(model.get("kind").asString()).isEqualTo("pods");
  }

  @Test
  void blank_owner_param_is_no_filter() {
    assertThat(rowNames(awaitRows("owner=", Set.of("web-1", "web-2", "db-1", "unlabeled"))))
        .containsExactlyInAnyOrder("web-1", "web-2", "db-1", "unlabeled");
  }

  @Test
  void owner_and_selector_and_together() {
    assertThat(
            rowNames(
                awaitRows(
                    "owner=" + OWNER_UID + "&selector=app%20in%20(web,db)",
                    Set.of("web-1", "web-2"))))
        .containsExactlyInAnyOrder("web-1", "web-2");
  }

  @Test
  void filters_compose_with_namespace() {
    assertThat(rowNames(awaitRows("namespace=" + NS + "&selector=app=web", Set.of("web-1", "web-2"))))
        .containsExactlyInAnyOrder("web-1", "web-2");
    JsonNode other = table("namespace=other&selector=app=web");
    assertThat(other.get("rows")).isEmpty();
  }

  @Test
  void malformed_selector_is_400_not_500() {
    for (String query :
        new String[] {
          "selector==bad",          // leading '=', no key
          "selector=app%20in%20(",  // unterminated value list
          "selector=app%20web"      // space-separated junk
        }) {
      ResponseEntity<String> response = getRaw(query);
      assertThat(response.getStatusCode())
          .as("GET table?%s -> 400", query)
          .isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(response.getBody())
          .as("400 body carries the parse error for ?%s", query)
          .isNotBlank();
    }
  }
}
