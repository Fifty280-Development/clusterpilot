package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.StatusBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
 * REQ-010.1 — the mutating quick-action endpoints. Wire-level gates against
 * the mock API server: scale issues a merge PATCH setting {@code
 * spec.replicas}; restart issues a merge PATCH adding the {@code
 * kubectl.kubernetes.io/restartedAt} pod-template annotation; delete issues a
 * DELETE carrying the requested {@code propagationPolicy} in its
 * DeleteOptions body; an API-server 403 surfaces verbatim in the result
 * payload ({@code success:false, status:403, message}).
 *
 * <p>The policy guard itself (read-only / protected-locked denials) is
 * covered by {@code MutationPolicyIT} — these tests connect OPEN so the
 * interceptor passes and the actions actually reach the cluster.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ActionServiceIT {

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
   * When non-null, any request whose path contains this substring is denied
   * with a Kubernetes {@code Status} 403 — simulating an RBAC denial.
   */
  private static volatile String denyPathSubstring;

  /**
   * Snapshots each request body via the non-destructive {@code getBytes()},
   * applies the forced-denial rule, then delegates to the real CRUD
   * dispatcher.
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
      String deny = denyPathSubstring;
      if (deny != null
          && request.getPath() != null
          && request.getPath().contains(deny)
          && "PATCH".equalsIgnoreCase(request.getMethod())) {
        String message =
            "User \"system:anonymous\" cannot patch resource \""
                + request.getPath()
                + "\" in API group: RBAC denied by test";
        String statusJson;
        try {
          statusJson =
              JSON.writeValueAsString(
                  new StatusBuilder()
                      .withStatus("Failure")
                      .withMessage(message)
                      .withReason("Forbidden")
                      .withCode(403)
                      .build());
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
        return new MockResponse()
            .setResponseCode(403)
            .addHeader("Content-Type", "application/json")
            .setBody(statusJson);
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
    requestDrainer = new Thread(ActionServiceIT::drainRequests, "action-request-drainer");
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
    denyPathSubstring = null;
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    denyPathSubstring = null;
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

  private String actionUrl(String kind, String ns, String name, String action) {
    return "/api/clusters/ctx/kinds/" + kind + "/" + ns + "/" + name + "/" + action;
  }

  private void createDeployment(String name, String namespace, int replicas) {
    adminClient
        .apps()
        .deployments()
        .inNamespace(namespace)
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(namespace)
                .endMetadata()
                .withNewSpec()
                .withReplicas(replicas)
                .withNewSelector()
                .addToMatchLabels("app", name)
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels("app", name)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("c")
                .withImage("nginx:latest")
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .build())
        .create();
    await(
        "deployment " + name + " retrievable",
        Duration.ofSeconds(10),
        () ->
            adminClient
                    .apps()
                    .deployments()
                    .inNamespace(namespace)
                    .withName(name)
                    .get()
                != null);
  }

  private Deployment deployment(String name, String namespace) {
    return adminClient.apps().deployments().inNamespace(namespace).withName(name).get();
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

  private JsonNode bodyOf(RecordedRequest request) {
    String raw = REQUEST_BODIES.get(request.getMethod() + " " + request.getPath());
    try {
      return JSON.readTree(raw);
    } catch (Exception e) {
      throw new AssertionError("request body not JSON: " + raw, e);
    }
  }

  private ResponseEntity<JsonNode> postAction(
      String kind, String ns, String name, String action, Object body) {
    return rest.postForEntity(
        url(actionUrl(kind, ns, name, action)), body, JsonNode.class);
  }

  // ------------------------------------------------------------------ scale

  /** REQ-010.1 gate: scale issues a merge PATCH setting spec.replicas. */
  @Test
  void scale_patches_replicas() {
    createDeployment("web", "team-a", 1);

    ResponseEntity<JsonNode> response =
        postAction("deployments", "team-a", "web", "scale", Map.of("replicas", 3));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("scale 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/replicas").asInt()).isEqualTo(3);

    assertThat(deployment("web", "team-a").getSpec().getReplicas()).isEqualTo(3);
  }

  /** Scale is a workload-kind action — a ConfigMap has no scale semantic. */
  @Test
  void scale_on_unsupported_kind_rejected() {
    ResponseEntity<JsonNode> response =
        postAction("configmaps", "team-a", "cm", "scale", Map.of("replicas", 3));
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
  }

  @Test
  void scale_rejects_negative_replicas() {
    createDeployment("web-neg", "team-a", 1);
    ResponseEntity<JsonNode> response =
        postAction("deployments", "team-a", "web-neg", "scale", Map.of("replicas", -1));
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
  }

  // ------------------------------------------------------------------ restart

  /**
   * REQ-010.1 gate: restart issues a merge PATCH setting the {@code
   * kubectl.kubernetes.io/restartedAt} annotation on the pod template.
   */
  @Test
  void restart_sets_restartedAt_annotation() {
    createDeployment("web-restart", "team-a", 1);

    ResponseEntity<JsonNode> response =
        postAction("deployments", "team-a", "web-restart", "restart", Map.of());

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("restart 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-restart");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    JsonNode annotation =
        sent.at("/spec/template/metadata/annotations/kubectl.kubernetes.io~1restartedAt");
    assertThat(annotation.isString())
        .as("patch carries the restartedAt annotation (patch: %s)", sent)
        .isTrue();
    assertThat(annotation.asString()).isNotBlank();

    JsonNode live =
        JSON.valueToTree(
            deployment("web-restart", "team-a")
                .getSpec()
                .getTemplate()
                .getMetadata()
                .getAnnotations());
    assertThat(live.get("kubectl.kubernetes.io/restartedAt").asString())
        .isEqualTo(annotation.asString());
  }

  /** Restart requires a pod template — a Pod itself cannot be "rollout restarted". */
  @Test
  void restart_on_unsupported_kind_rejected() {
    ResponseEntity<JsonNode> response =
        postAction("pods", "team-a", "pod-1", "restart", Map.of());
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
  }

  // ------------------------------------------------------------------ delete

  /**
   * REQ-010.1 gate: delete issues a DELETE whose DeleteOptions body carries
   * the requested propagation policy verbatim.
   */
  @ParameterizedTest
  @ValueSource(strings = {"Foreground", "Background", "Orphan"})
  void delete_honors_propagation_policy(String policy) {
    String name = "web-del-" + policy.toLowerCase();
    createDeployment(name, "team-a", 1);

    ResponseEntity<JsonNode> response =
        postAction("deployments", "team-a", name, "delete", Map.of("propagationPolicy", policy));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("delete(%s) 2xx (body: %s)", policy, response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> deletes =
        requestsTo("DELETE", "/apis/apps/v1/namespaces/team-a/deployments/" + name);
    assertThat(deletes).as("a DELETE request reached the API server").isNotEmpty();
    JsonNode deleteOptions = bodyOf(deletes.get(deletes.size() - 1));
    assertThat(deleteOptions.get("propagationPolicy").asString())
        .as("DeleteOptions carry the requested policy (body: %s)", deleteOptions)
        .isEqualTo(policy);
  }

  /** An unknown propagation policy is rejected 4xx, never passed through. */
  @Test
  void delete_rejects_unknown_policy() {
    createDeployment("web-del-bad", "team-a", 1);
    ResponseEntity<JsonNode> response =
        postAction(
            "deployments", "team-a", "web-del-bad", "delete",
            Map.of("propagationPolicy", "Sideways"));
    assertThat(response.getStatusCode().is4xxClientError()).isTrue();
    assertThat(deployment("web-del-bad", "team-a"))
        .as("rejected policy must not delete the object")
        .isNotNull();
  }

  // ------------------------------------------------------------------ errors

  /**
   * REQ-010.1 gate: an API-server 403 surfaces in the result payload —
   * {@code success:false, status:403, message} — not swallowed.
   */
  @Test
  void api_error_403_propagates_verbatim() {
    createDeployment("web-denied", "team-a", 1);
    denyPathSubstring = "/deployments/web-denied";

    ResponseEntity<JsonNode> response =
        postAction("deployments", "team-a", "web-denied", "scale", Map.of("replicas", 5));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody().get("success").asBoolean()).isFalse();
    assertThat(response.getBody().get("status").asInt()).isEqualTo(403);
    assertThat(response.getBody().get("message").asString())
        .contains("RBAC denied by test");
  }

  @Test
  void unknown_kind_returns_404() {
    ResponseEntity<JsonNode> response =
        postAction("frobnitzes", "team-a", "x", "scale", Map.of("replicas", 1));
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void unknown_context_returns_404() {
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ghost/kinds/deployments/team-a/web/scale"),
            Map.of("replicas", 1),
            JsonNode.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }
}
