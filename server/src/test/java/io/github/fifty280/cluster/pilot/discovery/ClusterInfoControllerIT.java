package io.github.fifty280.cluster.pilot.discovery;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.client.VersionInfo;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.ServerRequest;
import io.fabric8.mockwebserver.ServerResponse;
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
 * REQ-913 — {@code GET /api/clusters/{ctx}/info}. The mock API server runs
 * the mixed dispatcher: {@code /version} and {@code /api/v1/nodes}
 * expectations serve the version payload and node list, while the CRUD
 * dispatcher handles the connection machinery (the health-check probe hits
 * {@code /version} — the {@code always()} expectation keeps it reachable).
 * A second mock answers {@code /version} with a 500 to cover the
 * upstream-error → 502 mapping.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
@Import(ClusterInfoControllerIT.TestBeans.class)
class ClusterInfoControllerIT {

  private static KubernetesMockServer cluster;
  private static KubernetesMockServer broken;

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
    // /version is served by the server's own always() expectation — the
    // payload comes from setVersionInfo, not a user expectation.
    cluster.setVersionInfo(
        new VersionInfo.Builder()
            .withMajor("1")
            .withMinor("29")
            .withGitVersion("v1.29.3")
            .withGitCommit("abcdef1234")
            .withGitTreeState("clean")
            .withGoVersion("go1.24.0")
            .withCompiler("gc")
            .withPlatform("linux/amd64")
            .build());
  }

  @AfterAll
  static void stopClusters() {
    shutdownQuietly(cluster);
    shutdownQuietly(broken);
  }

  @TestConfiguration
  static class TestBeans {
    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of("ctx", cluster.url("/"), "ctx-bad", broken.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  @BeforeEach
  void connectAndServe() {
    cluster.expect().get().withPath("/api/v1/nodes").andReturn(200, NODE_LIST).always();
    // ctx-bad's nodes list fails upstream — /version stays reachable (the
    // server's built-in default) so the connection still comes up and the
    // endpoint surfaces the nodes failure as 502.
    broken
        .expect()
        .get()
        .withPath("/api/v1/nodes")
        .andReturn(500, Map.of("message", "boom"))
        .always();
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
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
  void infoReturnsVersionUrlAndNodeKubelets() {
    ResponseEntity<JsonNode> response =
        restTemplate.getForEntity(url("/api/clusters/ctx/info"), JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode body = response.getBody();
    JsonNode version = body.path("serverVersion");
    assertThat(version.path("major").asString()).isEqualTo("1");
    assertThat(version.path("minor").asString()).isEqualTo("29");
    assertThat(version.path("gitVersion").asString()).isEqualTo("v1.29.3");
    assertThat(version.path("platform").asString()).isEqualTo("linux/amd64");
    assertThat(body.path("controlPlaneUrl").asString())
        .isEqualTo(stripTrailingSlash(cluster.url("/")));

    List<JsonNode> nodes =
        StreamSupport.stream(body.path("nodes").spliterator(), false).toList();
    assertThat(nodes).hasSize(2);
    assertThat(nodes.get(0).path("name").asString()).isEqualTo("node-1");
    assertThat(nodes.get(0).path("kubeletVersion").asString()).isEqualTo("v1.29.3");
    assertThat(nodes.get(1).path("name").asString()).isEqualTo("node-2");
    assertThat(nodes.get(1).path("kubeletVersion").asString()).isEqualTo("v1.29.2");
  }

  @Test
  void unknownContextIs404() {
    ResponseEntity<String> response =
        restTemplate.getForEntity(url("/api/clusters/ghost/info"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody()).contains("error");
  }

  @Test
  void upstreamVersionFailureIs502() {
    connections.connect(new ConnectRequest("ctx-bad", ProtectionState.OPEN));
    ResponseEntity<String> response =
        restTemplate.getForEntity(url("/api/clusters/ctx-bad/info"), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).contains("error");
  }

  private static String stripTrailingSlash(String url) {
    return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
  }

  /** The mock cluster's {@code /api/v1/nodes} payload. */
  private static final Map<String, Object> NODE_LIST =
      Map.of(
          "apiVersion", "v1",
          "kind", "NodeList",
          "metadata", Map.of("resourceVersion", "1"),
          "items",
              List.of(
                  Map.of(
                      "metadata", Map.of("name", "node-1"),
                      "status", Map.of("nodeInfo", Map.of("kubeletVersion", "v1.29.3"))),
                  Map.of(
                      "metadata", Map.of("name", "node-2"),
                      "status", Map.of("nodeInfo", Map.of("kubeletVersion", "v1.29.2")))));
}
