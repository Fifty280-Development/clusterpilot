package io.github.fifty280.cluster.pilot.yaml;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesCrudDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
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
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-008.2 — the YAML endpoints behind the viewer/editor. The server fetches
 * the live object, computes a field-level diff, and applies a merge patch
 * containing ONLY the changed fields — never a full-object PUT. Invalid YAML
 * is rejected 4xx with a message.
 *
 * <p>REQ-008.3 — the diff preview returns a unified diff limited to the
 * actual change plus the exact patch document the UI later PATCHes back.
 *
 * <p>The mock API server records every request; assertions on the recorded
 * verb + body prove "patch only what changed".
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class YamlServiceIT {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static KubernetesMockServer cluster;

  /** Every request the mock API server received, drained in the background. */
  private static final ConcurrentLinkedQueue<RecordedRequest> REQUESTS =
      new ConcurrentLinkedQueue<>();

  /**
   * Request bodies keyed {@code "METHOD path"}, captured <em>before</em> the
   * CRUD dispatcher consumes them — its dispatch drains the shared body
   * buffer, so {@link RecordedRequest#getUtf8Body()} is empty by the time the
   * request reaches the queue.
   */
  private static final Map<String, String> REQUEST_BODIES = new ConcurrentHashMap<>();
  private static Thread requestDrainer;

  /**
   * Snapshots each request body via the non-destructive {@code getBytes()},
   * then delegates to the real CRUD dispatcher.
   */
  private static final class RecordingDispatcher extends Dispatcher {
    private final Dispatcher delegate = new KubernetesCrudDispatcher();

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      byte[] body = request.getBody() == null ? new byte[0] : request.getBody().getBytes();
      if (body.length > 0) {
        REQUEST_BODIES.put(
            request.getMethod() + " " + request.getPath(),
            new String(body, StandardCharsets.UTF_8));
      }
      return delegate.dispatch(request);
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }
  }

  @BeforeAll
  static void startCluster() {
    cluster =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            new LinkedHashMap<>(),
            new RecordingDispatcher(),
            false);
    cluster.start();
    requestDrainer = new Thread(YamlServiceIT::drainRequests, "yaml-request-drainer");
    requestDrainer.setDaemon(true);
    requestDrainer.start();
  }

  @AfterAll
  static void stopCluster() {
    requestDrainer.interrupt();
    shutdownQuietly(cluster);
  }

  private static void drainRequests() {
    try {
      while (true) {
        RecordedRequest request = cluster.takeRequest(1, TimeUnit.SECONDS);
        if (request != null) {
          REQUESTS.add(request);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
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

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    rest.postForEntity(url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    adminClient.close();
    try {
      rest.postForEntity(url("/api/clusters/ctx/disconnect"), null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private String yamlUrl(String kind, String name, String namespace) {
    return yamlUrl(kind, name, namespace, "");
  }

  private String yamlUrl(String kind, String name, String namespace, String suffix) {
    String path = "/api/clusters/ctx/kinds/" + kind + "/" + name + "/yaml" + suffix;
    return namespace == null ? path : path + "?namespace=" + namespace;
  }

  private void createConfigMap(String name, String namespace, Map<String, String> data) {
    adminClient
        .configMaps()
        .inNamespace(namespace)
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withData(data)
                .build())
        .create();
    // the live GET must observe the object
    await(
        "configmap " + name + " retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.configMaps().inNamespace(namespace).withName(name).get() != null);
  }

  private ResponseEntity<JsonNode> patchYaml(String kind, String name, String ns, Object body) {
    return rest.exchange(
        url(yamlUrl(kind, name, ns)), HttpMethod.PATCH, new HttpEntity<>(body), JsonNode.class);
  }

  private ResponseEntity<JsonNode> postDiff(String kind, String name, String ns, String yaml) {
    return rest.postForEntity(
        url(yamlUrl(kind, name, ns, "/diff")), Map.of("yaml", yaml), JsonNode.class);
  }

  private static List<RecordedRequest> requestsTo(String method, String pathSuffix) {
    return REQUESTS.stream()
        .filter(
            r ->
                method.equalsIgnoreCase(r.getMethod())
                    && r.getPath() != null
                    && r.getPath().endsWith(pathSuffix))
        .toList();
  }

  // ------------------------------------------------------------------ tests

  @Test
  void get_yaml_returns_live_object() {
    createConfigMap("cm-view", "team-a", Map.of("a", "1", "b", "2"));

    ResponseEntity<JsonNode> response =
        rest.getForEntity(url(yamlUrl("configmaps", "cm-view", "team-a")), JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    String yaml = response.getBody().get("yaml").asString();
    assertThat(yaml).contains("cm-view").contains("team-a");
    assertThat(yaml).contains("a:").contains("1");
  }

  @Test
  void unknown_object_returns_404() {
    ResponseEntity<String> response =
        rest.getForEntity(url(yamlUrl("configmaps", "missing", "team-a")), String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  /** REQ-008.2 gate: one changed field → PATCH containing only that field, never a PUT. */
  @Test
  void single_field_change_patches_only_that_field() {
    createConfigMap("cm-edit", "team-a", Map.of("a", "1", "b", "2"));

    // The submitted document changes data.a only; it also drops every
    // server-managed field (uid, resourceVersion, managedFields, status) —
    // those must NOT leak into the patch.
    String submitted =
        """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: cm-edit
          namespace: team-a
        data:
          a: "9"
          b: "2"
        """;

    ResponseEntity<JsonNode> preview = postDiff("configmaps", "cm-edit", "team-a", submitted);
    assertThat(preview.getStatusCode().is2xxSuccessful())
        .as("diff preview 2xx (body: %s)", preview.getBody())
        .isTrue();
    JsonNode patch = preview.getBody().get("patch");
    assertThat(preview.getBody().get("changed").asBoolean()).isTrue();
    assertThat(patch.propertyNames()).as("patch top-level keys").containsExactly("data");
    assertThat(patch.get("data").propertyNames())
        .as("patch touches only the changed field, not data.b")
        .containsExactly("a");
    assertThat(patch.get("data").get("a").asString()).isEqualTo("9");

    // The unified diff is limited to the changed line.
    String diff = preview.getBody().get("diff").asString();
    assertThat(diff).contains("@@").contains("+").contains("9");
    assertThat(diff).doesNotContain("-  b:").doesNotContain("+  b:");

    // Apply sends the previewed patch document back.
    ResponseEntity<JsonNode> applied =
        patchYaml("configmaps", "cm-edit", "team-a", Map.of("patch", patch));
    assertThat(applied.getStatusCode().is2xxSuccessful())
        .as("apply 2xx (body: %s)", applied.getBody())
        .isTrue();

    // The mock API server must have seen PATCH — never PUT — carrying only
    // the changed field.
    List<RecordedRequest> patches =
        requestsTo("PATCH", "/api/v1/namespaces/team-a/configmaps/cm-edit");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    RecordedRequest patchRequest = patches.get(patches.size() - 1);
    assertThat(patchRequest.getHeader("Content-Type"))
        .as("merge-patch content type")
        .contains("merge-patch+json");
    String rawBody = REQUEST_BODIES.get("PATCH " + patchRequest.getPath());
    JsonNode sent;
    try {
      sent = JSON.readTree(rawBody);
    } catch (Exception e) {
      throw new AssertionError("patch body not JSON: " + rawBody, e);
    }
    assertThat(sent.propertyNames()).containsExactly("data");
    assertThat(sent.get("data").propertyNames()).containsExactly("a");
    assertThat(sent.get("data").get("a").asString()).isEqualTo("9");
    assertThat(requestsTo("PUT", "/api/v1/namespaces/team-a/configmaps/cm-edit"))
        .as("no full-object PUT")
        .isEmpty();

    // And the change actually landed.
    var live = adminClient.configMaps().inNamespace("team-a").withName("cm-edit").get();
    assertThat(live.getData()).containsEntry("a", "9").containsEntry("b", "2");
  }

  @Test
  void unchanged_yaml_produces_empty_patch() {
    createConfigMap("cm-same", "team-a", Map.of("a", "1"));

    ResponseEntity<JsonNode> live =
        rest.getForEntity(url(yamlUrl("configmaps", "cm-same", "team-a")), JsonNode.class);
    String yaml = live.getBody().get("yaml").asString();

    ResponseEntity<JsonNode> preview = postDiff("configmaps", "cm-same", "team-a", yaml);
    assertThat(preview.getStatusCode().is2xxSuccessful()).isTrue();
    assertThat(preview.getBody().get("changed").asBoolean()).isFalse();
    assertThat(preview.getBody().get("patch").isEmpty()).isTrue();
  }

  /** REQ-008.2 gate: malformed YAML → 4xx with a message, never a 5xx or silent accept. */
  @Test
  void invalid_yaml_rejected_with_4xx_and_message() {
    createConfigMap("cm-bad", "team-a", Map.of("a", "1"));

    ResponseEntity<JsonNode> response =
        postDiff("configmaps", "cm-bad", "team-a", "data: [unclosed\n  : : :");

    assertThat(response.getStatusCode().is4xxClientError())
        .as("invalid YAML → 4xx (got %s)", response.getStatusCode())
        .isTrue();
    assertThat(response.getBody().toString()).isNotBlank();
  }

  @Test
  void non_object_yaml_rejected() {
    createConfigMap("cm-scalar", "team-a", Map.of("a", "1"));

    ResponseEntity<JsonNode> response = postDiff("configmaps", "cm-scalar", "team-a", "- just\n- a\n- list\n");
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
  }

  @Test
  void removed_field_is_patched_to_null() {
    createConfigMap("cm-del", "team-a", Map.of("a", "1", "b", "2"));

    String submitted =
        """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: cm-del
          namespace: team-a
        data:
          a: "1"
        """;

    ResponseEntity<JsonNode> preview = postDiff("configmaps", "cm-del", "team-a", submitted);
    JsonNode patch = preview.getBody().get("patch");
    // merge-patch semantics: removed field appears as an explicit null
    assertThat(patch.get("data").has("b")).isTrue();
    assertThat(patch.get("data").get("b").isNull()).isTrue();

    ResponseEntity<JsonNode> applied =
        patchYaml("configmaps", "cm-del", "team-a", Map.of("patch", patch));
    assertThat(applied.getStatusCode().is2xxSuccessful()).isTrue();
    var live = adminClient.configMaps().inNamespace("team-a").withName("cm-del").get();
    // merge-patch null = delete; the mock dispatcher stores the nulled key
    // (a real API server removes it) — either way "b" is gone as a value.
    assertThat(live.getData()).containsEntry("a", "1");
    assertThat(live.getData().get("b")).isNull();
  }

  @Test
  void malformed_patch_body_rejected() {
    createConfigMap("cm-p", "team-a", Map.of("a", "1"));
    ResponseEntity<JsonNode> response =
        patchYaml("configmaps", "cm-p", "team-a", Map.of("patch", "not-an-object"));
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
  }
}
