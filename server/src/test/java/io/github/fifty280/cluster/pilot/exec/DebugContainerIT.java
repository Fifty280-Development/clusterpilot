package io.github.fifty280.cluster.pilot.exec;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.EphemeralContainerBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.ServerRequest;
import io.fabric8.mockwebserver.ServerResponse;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterAll;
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
 * REQ-903.2 — {@code POST /api/clusters/{ctx}/pods/{ns}/{name}/debug}:
 * injects an ephemeral debug container by merge-patching {@code
 * spec.ephemeralContainers} through the pod's {@code ephemeralcontainers}
 * subresource (the {@code kubectl debug} mechanism). 202 on accepted; a
 * body without {@code image} is 400; an unknown context or pod is 404; the
 * POST is auto-gated by {@code MutationPolicyInterceptor} (read-only → 403
 * {@code mutation_denied}); upstream 4xx are mirrored and other upstream
 * failures become 502.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class DebugContainerIT {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private static KubernetesMockServer cluster;

  /**
   * Request bodies keyed {@code "METHOD path"}, captured <em>before</em> the
   * CRUD dispatcher consumes them — its dispatch drains the shared body
   * buffer (the {@code ActionServiceIT} pattern).
   */
  private static final Map<String, String> REQUEST_BODIES = new ConcurrentHashMap<>();

  /**
   * Snapshots each request body via the non-destructive {@code getBytes()},
   * then delegates to the mixed dispatcher — the {@code /ephemeralcontainers}
   * subresource path is answered by expectations (the CRUD dispatcher's path
   * grammar does not know it), everything else falls through to CRUD.
   */
  private static final class RecordingDispatcher extends Dispatcher {
    private final Dispatcher delegate;

    private RecordingDispatcher(Map<ServerRequest, Queue<ServerResponse>> expectations) {
      this.delegate = new KubernetesMixedDispatcher(expectations);
    }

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
    Map<ServerRequest, Queue<ServerResponse>> expectations = new LinkedHashMap<>();
    cluster =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            expectations,
            new RecordingDispatcher(expectations),
            false);
    cluster.start();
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
      return sourceOf(Map.of(
          "ctx", cluster.url("/"),
          "ro", cluster.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient rest;
  @Autowired DebugContainerService debugService;

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    REQUEST_BODIES.clear();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    rest.postForEntity(
        url("/api/clusters/ro/connect"), Map.of("protection", "READ_ONLY"), String.class);
  }

  // ---------------------------------------------------------------- helpers

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private void createPod(String namespace, String name) {
    Pod pod =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .endMetadata()
            .withNewSpec()
            .addNewContainer()
            .withName("app")
            .withImage("nginx:latest")
            .endContainer()
            .endSpec()
            .build();
    adminClient.pods().inNamespace(namespace).resource(pod).create();
  }

  /**
   * The {@code ephemeralcontainers} subresource is outside the CRUD
   * dispatcher's path grammar — answer PATCHes to it with a canned pod;
   * the request bodies are asserted via {@link #REQUEST_BODIES}.
   */
  private static void expectEphemeralPatch(String namespace, String pod) {
    cluster
        .expect()
        .patch()
        .withPath("/api/v1/namespaces/" + namespace + "/pods/" + pod + "/ephemeralcontainers")
        .andReturn(
            200,
            new PodBuilder()
                .withNewMetadata()
                .withName(pod)
                .withNamespace(namespace)
                .endMetadata()
                .build())
        .always();
  }

  private ResponseEntity<JsonNode> postDebug(String ctx, String ns, String pod, Object body) {
    return rest.postForEntity(
        url("/api/clusters/" + ctx + "/pods/" + ns + "/" + pod + "/debug"),
        body,
        JsonNode.class);
  }

  private static JsonNode patchBody(String key) {
    String body = REQUEST_BODIES.get(key);
    assertThat(body).as("recorded request body for " + key).isNotNull();
    try {
      return JSON.readTree(body);
    } catch (Exception e) {
      throw new AssertionError("unparsable request body: " + body, e);
    }
  }

  // ------------------------------------------------------------------ tests

  @Test
  void debug_patches_ephemeral_containers_subresource() throws Exception {
    createPod("ns", "p1");
    expectEphemeralPatch("ns", "p1");

    ResponseEntity<JsonNode> response =
        postDebug(
            "ctx",
            "ns",
            "p1",
            Map.of(
                "image", "busybox:latest",
                "command", List.of("sh", "-c", "sleep 3600"),
                "targetContainer", "app",
                "name", "dbg-1"));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    // The PATCH went to the ephemeralcontainers subresource carrying the
    // whole spec.ephemeralContainers list (JSON merge patch) — the kubectl
    // debug mechanism.
    String key = "PATCH /api/v1/namespaces/ns/pods/p1/ephemeralcontainers";
    await("ephemeralcontainers PATCH recorded", TIMEOUT, () -> REQUEST_BODIES.containsKey(key));
    JsonNode patch = patchBody(key);
    JsonNode containers = patch.at("/spec/ephemeralContainers");
    assertThat(containers.isArray()).isTrue();
    assertThat(containers).hasSize(1);
    JsonNode ephemeral = containers.get(0);
    assertThat(ephemeral.get("name").asString()).isEqualTo("dbg-1");
    assertThat(ephemeral.get("image").asString()).isEqualTo("busybox:latest");
    assertThat(ephemeral.get("targetContainerName").asString()).isEqualTo("app");
    assertThat(ephemeral.get("command"))
        .extracting(JsonNode::asString)
        .containsExactly("sh", "-c", "sleep 3600");
  }

  @Test
  void debug_generates_a_debugger_name_and_appends_to_existing() throws Exception {
    createPod("ns", "p2");
    expectEphemeralPatch("ns", "p2");

    ResponseEntity<JsonNode> response =
        postDebug("ctx", "ns", "p2", Map.of("image", "alpine:latest"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

    // The generated name follows kubectl's debugger-<rand> shape.
    String key = "PATCH /api/v1/namespaces/ns/pods/p2/ephemeralcontainers";
    await("ephemeralcontainers PATCH recorded", TIMEOUT, () -> REQUEST_BODIES.containsKey(key));
    JsonNode firstPatch = patchBody(key);
    JsonNode first = firstPatch.at("/spec/ephemeralContainers").get(0);
    assertThat(first.get("name").asString()).startsWith("debugger-");
    assertThat(first.get("image").asString()).isEqualTo("alpine:latest");

    // Simulate the apiserver having applied the first patch (the canned
    // expectation does not persist) — a second debug must carry the
    // existing ephemeral container plus the new one in one merge patch.
    Pod pod = adminClient.pods().inNamespace("ns").withName("p2").get();
    pod.getSpec()
        .setEphemeralContainers(
            List.of(
                new EphemeralContainerBuilder()
                    .withName(first.get("name").asString())
                    .withImage("alpine:latest")
                    .build()));
    adminClient.pods().inNamespace("ns").resource(pod).update();

    ResponseEntity<JsonNode> second =
        postDebug("ctx", "ns", "p2", Map.of("image", "busybox:latest", "name", "dbg-2"));
    assertThat(second.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    await("second ephemeralcontainers PATCH recorded", TIMEOUT,
        () -> !REQUEST_BODIES.get(key).equals(firstPatch.toString()));
    JsonNode patch = patchBody(key);
    assertThat(patch.at("/spec/ephemeralContainers")).hasSize(2);
    assertThat(patch.at("/spec/ephemeralContainers").get(1).get("name").asString())
        .isEqualTo("dbg-2");
  }

  @Test
  void debug_without_image_is_bad_request() {
    createPod("ns", "p3");

    ResponseEntity<JsonNode> noBody = postDebug("ctx", "ns", "p3", null);
    assertThat(noBody.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

    ResponseEntity<JsonNode> emptyImage = postDebug("ctx", "ns", "p3", Map.of());
    assertThat(emptyImage.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

    ResponseEntity<JsonNode> blankImage =
        postDebug("ctx", "ns", "p3", Map.of("image", "  "));
    assertThat(blankImage.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @Test
  void debug_on_unknown_context_is_not_found() {
    ResponseEntity<JsonNode> response =
        postDebug("ghost", "ns", "p1", Map.of("image", "busybox"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void debug_on_unknown_pod_is_not_found() {
    ResponseEntity<JsonNode> response =
        postDebug("ctx", "ns", "ghost-pod", Map.of("image", "busybox"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void debug_post_is_policy_gated() {
    // MutationPolicyInterceptor denies the POST before the controller —
    // the read-only connection's mutation policy applies to /api/clusters/**.
    ResponseEntity<JsonNode> response =
        postDebug("ro", "ns", "p1", Map.of("image", "busybox"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody().get("error").asString()).isEqualTo("mutation_denied");
  }
}
