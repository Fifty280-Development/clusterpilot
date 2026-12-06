package io.github.fifty280.cluster.pilot.discovery;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.crd.CrdFixtures;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.ServerRequest;
import io.fabric8.mockwebserver.ServerResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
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
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-912 — {@code GET /api/clusters/{ctx}/explain/{kind}[?path=]}. The mock
 * API server runs the mixed dispatcher: a canned {@code /openapi/v2}
 * document serves the schema lookups while the CRUD dispatcher handles the
 * discovery machinery (CRD watch/list). A second mock answers {@code
 * /openapi/v2} with a 500 to cover the upstream-error → 502 mapping.
 *
 * <p>Projection detail (display types, $ref chains, the recursion guard) is
 * unit-tested in {@link ExplainServiceTest}; here the wire-level gates are
 * asserted: 200 trees, path drilling, and the 404 matrix for unknown
 * context/kind/path.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(ExplainControllerIT.TestBeans.class)
class ExplainControllerIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private static KubernetesMockServer cluster;
  private static KubernetesMockServer broken;
  private static KubernetesClient admin;

  private static KubernetesMockServer start(
      Map<ServerRequest, Queue<ServerResponse>> responses) {
    KubernetesMockServer server =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            responses,
            new KubernetesMixedDispatcher(responses),
            false);
    server.init();
    return server;
  }

  @BeforeAll
  static void startClusters() {
    cluster = start(new LinkedHashMap<>());
    broken = start(new LinkedHashMap<>());
    admin = cluster.createClient();
    admin.apiextensions().v1().customResourceDefinitions()
        .resource(CrdFixtures.widgetCrd())
        .create();
  }

  @AfterAll
  static void stopClusters() {
    admin.close();
    shutdownQuietly(cluster);
    shutdownQuietly(broken);
  }

  @TestConfiguration
  static class TestBeans {
    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(
          Map.of("ctx", cluster.url("/"), "ctx-bad", broken.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired KindRegistry registry;

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @BeforeEach
  void connectAndServeSchemas() throws IOException {
    cluster
        .expect()
        .get()
        .withPath("/openapi/v2")
        .andReturn(200, KubeJson.MAPPER.readTree(OPENAPI_DOC))
        .always();
    broken
        .expect()
        .get()
        .withPath("/openapi/v2")
        .andReturn(500, Map.of("message", "openapi boom"))
        .always();
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    await("widget CRD kind registered", TIMEOUT,
        () -> registry.resolve("widgets.example.com").isPresent());
  }

  @AfterEach
  void disconnect() {
    try {
      connections.disconnect("ctx");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // a test may have disconnected already
    }
    try {
      connections.disconnect("ctx-bad");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // ctx-bad is only connected by the 502 test
    }
  }

  @Test
  void explainReturnsTheSchemaDocTree() {
    ResponseEntity<JsonNode> response =
        restTemplate.getForEntity(url("/api/clusters/ctx/explain/pods"), JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode root = response.getBody();
    assertThat(root.path("name").asString()).isEqualTo("Pod");
    assertThat(root.path("type").asString()).isEqualTo("Object");
    assertThat(root.path("description").asString())
        .isEqualTo("Pod is a collection of containers that can run on a host.");
    assertThat(fieldNames(root))
        .contains("apiVersion", "kind", "metadata", "spec", "status");
  }

  @Test
  void kindAliasesResolve() {
    for (String spelling : List.of("pod", "Pod", "pods")) {
      ResponseEntity<JsonNode> response =
          restTemplate.getForEntity(
              url("/api/clusters/ctx/explain/" + spelling), JsonNode.class);
      assertThat(response.getStatusCode()).as("explain " + spelling).isEqualTo(HttpStatus.OK);
      assertThat(response.getBody().path("name").asString()).isEqualTo("Pod");
    }
  }

  @Test
  void pathDrillsToTheFieldSubtree() {
    ResponseEntity<JsonNode> response =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/pods?path=spec.containers"), JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode node = response.getBody();
    assertThat(node.path("name").asString()).isEqualTo("containers");
    assertThat(node.path("type").asString()).isEqualTo("[]Object");
    assertThat(fieldNames(node)).contains("name", "image");
    // deeper drilling
    ResponseEntity<JsonNode> image =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/pods?path=spec.containers.image"), JsonNode.class);
    assertThat(image.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(image.getBody().path("name").asString()).isEqualTo("image");
    assertThat(image.getBody().path("type").asString()).isEqualTo("string");
  }

  @Test
  void discoveredCrdKindIsExplainable() {
    ResponseEntity<JsonNode> response =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/widgets.example.com"), JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().path("name").asString()).isEqualTo("Widget");
    assertThat(response.getBody().path("description").asString())
        .isEqualTo("Widget is an example custom resource.");
  }

  @Test
  void unknownContextKindAndPathAre404() {
    ResponseEntity<String> ctx404 =
        restTemplate.getForEntity(
            url("/api/clusters/ghost/explain/pods"), String.class);
    assertThat(ctx404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    ResponseEntity<String> kind404 =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/frobnitzes"), String.class);
    assertThat(kind404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    ResponseEntity<String> path404 =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/pods?path=spec.bogus"), String.class);
    assertThat(path404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    // drilling under a leaf field is also a 404
    ResponseEntity<String> leaf404 =
        restTemplate.getForEntity(
            url("/api/clusters/ctx/explain/pods?path=metadata.labels.app"), String.class);
    assertThat(leaf404.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void upstreamOpenApiFailureIs502() {
    connections.connect(new ConnectRequest("ctx-bad", ProtectionState.OPEN));
    ResponseEntity<String> response =
        restTemplate.getForEntity(
            url("/api/clusters/ctx-bad/explain/pods"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).contains("error");
  }

  private static List<String> fieldNames(JsonNode node) {
    return StreamSupport.stream(node.path("fields").spliterator(), false)
        .map(f -> f.path("name").asString())
        .toList();
  }

  /** Minimal OpenAPI v2 document — Pod schema plus the widget CRD's. */
  private static final String OPENAPI_DOC =
      """
      {
        "swagger": "2.0",
        "info": {"title": "mock", "version": "v1"},
        "paths": {},
        "definitions": {
          "io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta": {
            "description": "Standard object's metadata.",
            "properties": {
              "name": {"type": "string", "description": "Name must be unique."},
              "namespace": {"type": "string"},
              "labels": {
                "type": "object",
                "description": "Map of string keys and values.",
                "additionalProperties": {"type": "string"}
              }
            }
          },
          "io.k8s.api.core.v1.Pod": {
            "description": "Pod is a collection of containers that can run on a host.",
            "x-kubernetes-group-version-kind": [
              {"group": "", "version": "v1", "kind": "Pod"}
            ],
            "properties": {
              "apiVersion": {"type": "string"},
              "kind": {"type": "string"},
              "metadata": {
                "description": "Standard object's metadata.",
                "$ref": "#/definitions/io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta"
              },
              "spec": {
                "description": "Specification of the desired behavior of the pod.",
                "$ref": "#/definitions/io.k8s.api.core.v1.PodSpec"
              },
              "status": {
                "description": "Most recently observed status of the pod.",
                "$ref": "#/definitions/io.k8s.api.core.v1.PodStatus"
              }
            }
          },
          "io.k8s.api.core.v1.PodSpec": {
            "description": "PodSpec is a description of a pod.",
            "properties": {
              "containers": {
                "type": "array",
                "description": "List of containers belonging to the pod.",
                "items": {"$ref": "#/definitions/io.k8s.api.core.v1.Container"}
              },
              "nodeName": {"type": "string"}
            }
          },
          "io.k8s.api.core.v1.Container": {
            "description": "A single application container.",
            "properties": {
              "name": {"type": "string", "description": "Name of the container."},
              "image": {"type": "string", "description": "Container image name."}
            }
          },
          "io.k8s.api.core.v1.PodStatus": {
            "description": "PodStatus represents information about the status of a pod.",
            "properties": {
              "phase": {"type": "string"}
            }
          },
          "com.example.v1.Widget": {
            "description": "Widget is an example custom resource.",
            "x-kubernetes-group-version-kind": [
              {"group": "example.com", "version": "v1", "kind": "Widget"}
            ],
            "properties": {
              "spec": {
                "type": "object",
                "properties": {"replicas": {"type": "integer"}}
              }
            }
          }
        }
      }
      """;
}
