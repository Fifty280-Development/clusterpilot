package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.time.Duration;
import java.util.Map;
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
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-103.2 — {@code GET /api/clusters/{ctx}/diff} returns the resolved
 * {@code {source, target}} YAML pair in one response. The target is either
 * {@code ?target=last-applied} or a live ref via
 * {@code targetContext/targetNamespace/targetKind/targetName} (each
 * defaulting to the source side). A cross-context target resolves through the
 * caller's own session map — an unknown target context is a 404, never
 * another principal's data. Under hosted mode the path convention means
 * {@code ClusterAuthorizationInterceptor} already denies contexts outside the
 * caller's visible set; locally, an unconnected context is likewise a 404.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class DiffControllerIT {

  private static KubernetesMockServer serverA;
  private static KubernetesMockServer serverB;

  @BeforeAll
  static void startClusters() {
    serverA = startMockServer();
    serverB = startMockServer();
  }

  @AfterAll
  static void stopClusters() {
    shutdownQuietly(serverA);
    shutdownQuietly(serverB);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    io.github.fifty280.cluster.pilot.cluster.CredentialSource stubCredentialSource() {
      return sourceOf(
          Map.of(
              "ctx-a", serverA.url("/"),
              "ctx-b", serverB.url("/")));
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;

  private KubernetesClient adminA;
  private KubernetesClient adminB;

  @BeforeEach
  void connectClusters() {
    adminA = serverA.createClient();
    adminB = serverB.createClient();
    rest.postForEntity(
        url("/api/clusters/ctx-a/connect"), Map.of("protection", "OPEN"), String.class);
    rest.postForEntity(
        url("/api/clusters/ctx-b/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    adminA.close();
    adminB.close();
    for (String ctx : new String[] {"ctx-a", "ctx-b"}) {
      try {
        rest.postForEntity(url("/api/clusters/" + ctx + "/disconnect"), null, String.class);
      } catch (RuntimeException ignored) {
        // already disconnected by the test
      }
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private String diffUrl(String query) {
    return "/api/clusters/ctx-a/diff?" + query;
  }

  private void createConfigMap(
      KubernetesClient admin, String name, String namespace, Map<String, String> data) {
    createConfigMap(admin, name, namespace, data, null, Map.of());
  }

  private void createConfigMap(
      KubernetesClient admin,
      String name,
      String namespace,
      Map<String, String> data,
      String lastAppliedJson) {
    createConfigMap(admin, name, namespace, data, lastAppliedJson, Map.of());
  }

  private void createConfigMap(
      KubernetesClient admin,
      String name,
      String namespace,
      Map<String, String> data,
      String lastAppliedJson,
      Map<String, String> labels) {
    var builder =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .endMetadata()
            .withData(data);
    if (lastAppliedJson != null) {
      builder
          .editMetadata()
          .addToAnnotations(
              "kubectl.kubernetes.io/last-applied-configuration", lastAppliedJson)
          .endMetadata();
    }
    admin.configMaps().inNamespace(namespace).resource(builder.build()).create();
    await(
        "configmap " + name + " retrievable",
        Duration.ofSeconds(10),
        () -> admin.configMaps().inNamespace(namespace).withName(name).get() != null);
  }

  // ------------------------------------------------------------------ tests

  /** REQ-103.2 gate: one GET returns the {source, target} YAML pair. */
  @Test
  void get_returns_source_and_target_pair() {
    createConfigMap(adminA, "cm-src", "team-a", Map.of("a", "1", "b", "2"));
    createConfigMap(adminA, "cm-tgt", "team-a", Map.of("a", "9", "b", "2"));

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(diffUrl("kind=configmaps&namespace=team-a&name=cm-src&targetName=cm-tgt")),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET diff 2xx (body: %s)", response.getBody())
        .isTrue();
    JsonNode source = response.getBody().get("source");
    assertThat(source.get("context").asString()).isEqualTo("ctx-a");
    assertThat(source.get("namespace").asString()).isEqualTo("team-a");
    assertThat(source.get("kind").asString()).isEqualTo("ConfigMap");
    assertThat(source.get("name").asString()).isEqualTo("cm-src");
    assertThat(source.get("yaml").asString()).contains("cm-src").contains("a: \"1\"");
    JsonNode target = response.getBody().get("target");
    assertThat(target.get("description").asString()).contains("cm-tgt");
    assertThat(target.get("yaml").asString()).contains("cm-tgt").contains("a: \"9\"");
  }

  /** REQ-103.2 gate: a target on a different connected cluster is honored. */
  @Test
  void cross_context_target_resolves_on_its_own_cluster() {
    createConfigMap(adminA, "cm-local", "team-a", Map.of("a", "1"));
    createConfigMap(adminB, "cm-peer", "team-a", Map.of("a", "7"));

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-local"
                        + "&targetContext=ctx-b&targetName=cm-peer")),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("cross-context diff 2xx (body: %s)", response.getBody())
        .isTrue();
    JsonNode target = response.getBody().get("target");
    assertThat(target.get("description").asString()).contains("ctx-b");
    assertThat(target.get("yaml").asString()).contains("cm-peer").contains("a: \"7\"");
    assertThat(response.getBody().get("source").get("yaml").asString()).contains("a: \"1\"");
  }

  @Test
  void last_applied_target_via_rest() {
    String applied =
        "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"cm-app\","
            + "\"namespace\":\"team-a\"},\"data\":{\"a\":\"1\"}}";
    createConfigMap(adminA, "cm-app", "team-a", Map.of("a", "2"), applied);

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(diffUrl("kind=configmaps&namespace=team-a&name=cm-app&target=last-applied")),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("last-applied diff 2xx (body: %s)", response.getBody())
        .isTrue();
    JsonNode target = response.getBody().get("target");
    assertThat(target.get("yaml").asString())
        .contains("a: \"1\"")
        .doesNotContain("{\"apiVersion\"");
    assertThat(response.getBody().get("source").get("yaml").asString()).contains("a: \"2\"");
  }

  /**
   * REQ-208.1 — {@code ignoreMeta}/{@code ignoreStatus} plumb through to the
   * service: a labels-only delta between two live objects collapses to
   * name/namespace-only metadata under the flags and remains visible without
   * them.
   */
  @Test
  void ignore_flags_strip_metadata_delta() {
    createConfigMap(
        adminA, "cm-ig-src", "team-a", Map.of("a", "1"), null, Map.of("track", "src"));
    createConfigMap(
        adminA, "cm-ig-tgt", "team-a", Map.of("a", "1"), null, Map.of("track", "tgt"));

    ResponseEntity<JsonNode> flagged =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-ig-src&targetName=cm-ig-tgt"
                        + "&ignoreMeta=true&ignoreStatus=true")),
            JsonNode.class);

    assertThat(flagged.getStatusCode().is2xxSuccessful())
        .as("flagged diff 2xx (body: %s)", flagged.getBody())
        .isTrue();
    assertThat(flagged.getBody().get("source").get("yaml").asString())
        .doesNotContain("track")
        .doesNotContain("labels");
    assertThat(flagged.getBody().get("target").get("yaml").asString())
        .doesNotContain("track")
        .doesNotContain("labels");

    ResponseEntity<JsonNode> plain =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-ig-src&targetName=cm-ig-tgt")),
            JsonNode.class);

    assertThat(plain.getStatusCode().is2xxSuccessful()).isTrue();
    assertThat(plain.getBody().get("source").get("yaml").asString()).contains("track: \"src\"");
    assertThat(plain.getBody().get("target").get("yaml").asString()).contains("track: \"tgt\"");
  }

  /**
   * REQ-208.1 — the flags apply identically to the last-applied target: the
   * embedded document's labels and {@code status} block are stripped along
   * with the live side's.
   */
  @Test
  void ignore_flags_apply_to_last_applied_target() {
    String applied =
        "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"cm-la\","
            + "\"namespace\":\"team-a\",\"labels\":{\"track\":\"applied\"}},"
            + "\"data\":{\"a\":\"1\"},\"status\":{\"observed\":true}}";
    createConfigMap(
        adminA, "cm-la", "team-a", Map.of("a", "1"), applied, Map.of("track", "live"));

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-la&target=last-applied"
                        + "&ignoreMeta=true&ignoreStatus=true")),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("flagged last-applied diff 2xx (body: %s)", response.getBody())
        .isTrue();
    String sourceYaml = response.getBody().get("source").get("yaml").asString();
    String targetYaml = response.getBody().get("target").get("yaml").asString();
    assertThat(sourceYaml).doesNotContain("track").doesNotContain("labels");
    assertThat(targetYaml)
        .doesNotContain("track")
        .doesNotContain("labels")
        .doesNotContain("observed");
  }

  @Test
  void unknown_source_context_is_404() {
    ResponseEntity<String> response =
        rest.getForEntity(
            url(
                "/api/clusters/nope/diff?"
                    + "kind=configmaps&namespace=team-a&name=x&target=last-applied"),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void unknown_target_context_is_404() {
    createConfigMap(adminA, "cm-utc", "team-a", Map.of("a", "1"));

    ResponseEntity<String> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-utc"
                        + "&targetContext=nope&targetName=cm-x")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void missing_target_object_is_404() {
    createConfigMap(adminA, "cm-here", "team-a", Map.of("a", "1"));

    ResponseEntity<String> response =
        rest.getForEntity(
            url(diffUrl("kind=configmaps&namespace=team-a&name=cm-here&targetName=cm-gone")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void missing_source_object_is_404() {
    ResponseEntity<String> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-missing&target=last-applied")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void missing_annotation_target_is_404() {
    createConfigMap(adminA, "cm-plain", "team-a", Map.of("a", "1"));

    ResponseEntity<String> response =
        rest.getForEntity(
            url(diffUrl("kind=configmaps&namespace=team-a&name=cm-plain&target=last-applied")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void no_target_params_is_400() {
    createConfigMap(adminA, "cm-notgt", "team-a", Map.of("a", "1"));

    ResponseEntity<String> response =
        rest.getForEntity(
            url(diffUrl("kind=configmaps&namespace=team-a&name=cm-notgt")), String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(400);
    assertThat(response.getBody()).contains("error");
  }

  @Test
  void conflicting_target_params_is_400() {
    createConfigMap(adminA, "cm-conflict", "team-a", Map.of("a", "1"));

    ResponseEntity<String> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=configmaps&namespace=team-a&name=cm-conflict"
                        + "&target=last-applied&targetContext=ctx-b")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(400);
  }

  @Test
  void unknown_kind_is_404() {
    ResponseEntity<String> response =
        rest.getForEntity(
            url(
                diffUrl(
                    "kind=frobnosticators&namespace=team-a&name=x&target=last-applied")),
            String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }
}
