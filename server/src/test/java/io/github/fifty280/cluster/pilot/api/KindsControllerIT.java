package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCrdWithColumns;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
 * REQ-104.3 — {@code GET /api/clusters/{ctx}/kinds} serves the kind picker:
 * the registry's full membership (static + dynamically discovered CRD kinds)
 * with each kind's column model. Membership is live — a discovered CRD kind
 * appears on registration and disappears when its CRD is deleted. Dynamic
 * kinds are scoped to the requesting session's own discoveries: the registry
 * is global, so a CRD found only on another context's cluster must not leak
 * into this picker's list (FIX-review-crd-list-watch minor-1).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class KindsControllerIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(15);

  private static KubernetesMockServer cluster;
  private static KubernetesMockServer clusterB;

  @BeforeAll
  static void startClusters() {
    cluster = startMockServer();
    clusterB = startMockServer();
  }

  @AfterAll
  static void stopClusters() {
    shutdownQuietly(cluster);
    shutdownQuietly(clusterB);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    io.github.fifty280.cluster.pilot.cluster.CredentialSource stubCredentialSource() {
      return sourceOf(
          Map.of(
              "ctx", cluster.url("/"),
              "ctx-b", clusterB.url("/")));
    }
  }

  @LocalServerPort int port;
  @Autowired LocalRestClient rest;
  @Autowired KindRegistry registry;
  @Autowired io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager connections;

  private KubernetesClient admin;

  @BeforeEach
  void connectCluster() {
    admin = cluster.createClient();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    assertThat(connections.session("ctx")).isPresent();
  }

  @AfterEach
  void tearDown() {
    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .withName("widgets.example.com")
        .delete();
    admin.close();
    for (String context : List.of("ctx", "ctx-b")) {
      try {
        rest.postForEntity(url("/api/clusters/" + context + "/disconnect"), null, String.class);
      } catch (RuntimeException ignored) {
        // already disconnected by the test
      }
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private JsonNode kinds(String context) {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(url("/api/clusters/" + context + "/kinds"), JsonNode.class);
    assertThat(response.getStatusCode())
        .as("GET /kinds -> 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    return response.getBody();
  }

  private static Optional<JsonNode> kindEntry(JsonNode kinds, String kind) {
    return StreamSupport.stream(kinds.spliterator(), false)
        .filter(k -> kind.equals(k.get("kind").asString()))
        .findFirst();
  }

  @Test
  void kinds_reflect_registry_membership_live() {
    JsonNode kinds = kinds("ctx");

    // Static kinds are always present.
    JsonNode pods = kindEntry(kinds, "pods").orElseThrow();
    assertThat(pods.get("kindName").asString()).isEqualTo("Pod");
    assertThat(pods.get("namespaced").asBoolean()).isTrue();
    assertThat(pods.get("columns").isArray()).isTrue();

    // Nothing dynamic before the CRD is discovered.
    assertThat(kindEntry(kinds, "widgets.example.com")).isEmpty();

    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .resource(widgetCrdWithColumns())
        .create();
    await(
        "KindDef for widgets.example.com registered",
        TIMEOUT,
        () -> registry.resolve("widgets.example.com").isPresent());

    kinds = kinds("ctx");
    final JsonNode afterRegister = kinds;
    JsonNode widgets =
        kindEntry(afterRegister, "widgets.example.com")
            .orElseThrow(() -> new AssertionError("no widgets.example.com in " + afterRegister));
    assertThat(widgets.get("kindName").asString()).isEqualTo("Widget");
    assertThat(widgets.get("namespaced").asBoolean()).isTrue();
    // The picker's column model — framing + additionalPrinterColumns.
    assertThat(
            StreamSupport.stream(widgets.get("columns").spliterator(), false)
                .map(c -> c.get("key").asString())
                .toList())
        .containsExactly("kind", "name", "namespace", "replicas", "phase", "ready", "since", "age");

    // And the kind disappears again when its CRD is deleted.
    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .withName("widgets.example.com")
        .delete();
    await(
        "KindDef for widgets.example.com deregistered",
        TIMEOUT,
        () -> registry.resolve("widgets.example.com").isEmpty());
    assertThat(kindEntry(kinds("ctx"), "widgets.example.com")).isEmpty();
  }

  @Test
  void kinds_omits_kinds_claimed_only_by_other_contexts_sessions() {
    // ctx-b connects to a second cluster that has no such CRD.
    rest.postForEntity(
        url("/api/clusters/ctx-b/connect"), Map.of("protection", "OPEN"), String.class);
    assertThat(connections.session("ctx-b")).isPresent();

    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .resource(widgetCrdWithColumns())
        .create();
    await(
        "KindDef for widgets.example.com registered",
        TIMEOUT,
        () -> registry.resolve("widgets.example.com").isPresent());

    // The session that discovered the CRD advertises the kind.
    assertThat(kindEntry(kinds("ctx"), "widgets.example.com")).isPresent();

    // FIX-review-crd-list-watch minor-1: the registry is global, so an
    // unfiltered list would leak kinds discovered on another cluster into
    // this context's picker — and opening one would demand-start a retrying
    // informer for a CRD that does not exist there.
    assertThat(kindEntry(kinds("ctx-b"), "widgets.example.com"))
        .as("kind discovered only on ctx's cluster is not advertised for ctx-b")
        .isEmpty();
    // Static kinds are unaffected by the scoping.
    assertThat(kindEntry(kinds("ctx-b"), "pods")).isPresent();
  }

  @Test
  void kinds_404s_for_unknown_context() {
    ResponseEntity<String> response =
        rest.getForEntity(url("/api/clusters/nope/kinds"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
