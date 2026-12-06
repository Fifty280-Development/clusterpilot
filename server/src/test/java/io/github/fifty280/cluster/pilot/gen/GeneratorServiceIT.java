package io.github.fifty280.cluster.pilot.gen;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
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
 * REQ-910 — the kubectl generators. Wire-level gates against the mock API
 * server:
 *
 * <ul>
 *   <li>{@code POST …/kinds/{kind}/{ns}/{name}/expose} reads the workload,
 *       then POSTs a {@code v1 Service} whose {@code spec.selector} is the
 *       workload's pod-template labels ({@code spec.template.metadata.labels}
 *       for deployments/statefulsets/daemonsets/replicasets,
 *       {@code metadata.labels} for pods); the service name defaults to the
 *       target name and a name clash answers 409. Non-workload kinds answer
 *       400; a missing workload answers 404.
 *   <li>{@code POST …/namespaces/{ns}/create} builds a minimal manifest for
 *       {@code deployment} (image, replicas), {@code service} (port,
 *       targetPort), {@code configmap} (data) and {@code secret}
 *       (stringData), then creates it server-side; an unknown generator kind
 *       or missing required params answer 400, an existing object 409.
 * </ul>
 *
 * <p>Both endpoints are POSTs under {@code /api/clusters/**}, so the mutation
 * policy gates them automatically — the policy denial paths themselves are
 * covered by {@code MutationPolicyIT}; these tests connect OPEN.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class GeneratorServiceIT {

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
   * When non-null, any POST request whose path contains this substring is
   * denied with a Kubernetes {@code Status} 403 — simulating an RBAC denial
   * on a create.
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
          && "POST".equalsIgnoreCase(request.getMethod())) {
        String message =
            "User \"system:anonymous\" cannot create resource at \""
                + request.getPath()
                + "\": RBAC denied by test";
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
    requestDrainer = new Thread(GeneratorServiceIT::drainRequests, "generator-request-drainer");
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

  private void createDeployment(String name, String namespace, Map<String, String> labels) {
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
                .withReplicas(1)
                .withNewSelector()
                .addToMatchLabels(labels)
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels(labels)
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

  // ------------------------------------------------------------------ expose

  /**
   * REQ-910 gate: exposing a deployment POSTs a v1 Service whose selector is
   * the deployment's pod-template labels; the service name defaults to the
   * target name, the target port to the port.
   */
  @Test
  void expose_deployment_creates_service_with_template_selector() {
    createDeployment("web", "team-a", Map.of("app", "web", "tier", "frontend"));

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/web/expose"),
            Map.of("port", 80),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("expose 2xx (body: %s)", response.getBody())
        .isTrue();

    List<RecordedRequest> posts =
        requestsTo("POST", "/api/v1/namespaces/team-a/services");
    assertThat(posts).as("a POST reached the services endpoint").isNotEmpty();
    JsonNode sent = bodyOf(posts.get(posts.size() - 1));
    assertThat(sent.at("/spec/selector/app").asString()).isEqualTo("web");
    assertThat(sent.at("/spec/selector/tier").asString()).isEqualTo("frontend");
    assertThat(sent.at("/spec/ports/0/port").asInt()).isEqualTo(80);
    assertThat(sent.at("/spec/ports/0/targetPort").asInt()).isEqualTo(80);
    assertThat(sent.at("/spec/ports/0/protocol").asString()).isEqualTo("TCP");
    assertThat(sent.at("/spec/type").asString()).isEqualTo("ClusterIP");
    assertThat(sent.at("/metadata/name").asString()).isEqualTo("web");

    Service created =
        adminClient.services().inNamespace("team-a").withName("web").get();
    assertThat(created).isNotNull();
    assertThat(created.getSpec().getSelector())
        .containsEntry("app", "web")
        .containsEntry("tier", "frontend");
  }

  /** targetPort/protocol/type/name options land on the generated Service. */
  @Test
  void expose_honors_port_options_and_name() {
    createDeployment("web-opt", "team-a", Map.of("app", "web-opt"));

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/web-opt/expose"),
            Map.of(
                "port", 80,
                "targetPort", 8080,
                "protocol", "UDP",
                "type", "NodePort",
                "name", "web-opt-svc"),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("expose 2xx (body: %s)", response.getBody())
        .isTrue();

    Service created =
        adminClient.services().inNamespace("team-a").withName("web-opt-svc").get();
    assertThat(created).isNotNull();
    assertThat(created.getSpec().getType()).isEqualTo("NodePort");
    assertThat(created.getSpec().getPorts()).hasSize(1);
    assertThat(created.getSpec().getPorts().get(0).getPort()).isEqualTo(80);
    assertThat(created.getSpec().getPorts().get(0).getTargetPort().getIntVal()).isEqualTo(8080);
    assertThat(created.getSpec().getPorts().get(0).getProtocol()).isEqualTo("UDP");
  }

  /** Exposing a pod selects the pod's own metadata.labels. */
  @Test
  void expose_pod_uses_pod_labels() {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("solo")
                .withNamespace("team-a")
                .addToLabels("app", "solo")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("c")
                .withImage("nginx:latest")
                .endContainer()
                .endSpec()
                .build())
        .create();
    await(
        "pod solo retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.pods().inNamespace("team-a").withName("solo").get() != null);

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/pods/team-a/solo/expose"),
            Map.of("port", 8080),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("expose pod 2xx (body: %s)", response.getBody())
        .isTrue();
    Service created =
        adminClient.services().inNamespace("team-a").withName("solo").get();
    assertThat(created).isNotNull();
    assertThat(created.getSpec().getSelector()).containsEntry("app", "solo");
  }

  /** A kind with no pod labels — configmaps — is rejected 400. */
  @Test
  void expose_unsupported_kind_rejected() {
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/configmaps/team-a/cm/expose"),
            Map.of("port", 80),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** A service already holding the requested name answers 409. */
  @Test
  void expose_existing_service_name_conflicts() {
    createDeployment("web-dupe", "team-a", Map.of("app", "web-dupe"));
    adminClient
        .services()
        .inNamespace("team-a")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("web-dupe")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewPort()
                .withPort(81)
                .endPort()
                .endSpec()
                .build())
        .create();
    await(
        "service web-dupe retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.services().inNamespace("team-a").withName("web-dupe").get() != null);

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/web-dupe/expose"),
            Map.of("port", 80),
            JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void expose_missing_port_rejected() {
    createDeployment("web-noport", "team-a", Map.of("app", "web-noport"));
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/web-noport/expose"),
            Map.of(),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void expose_missing_workload_404() {
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/ghost/expose"),
            Map.of("port", 80),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void expose_unknown_kind_404() {
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/frobnitzes/team-a/x/expose"),
            Map.of("port", 80),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void expose_upstream_error_mirrored() {
    createDeployment("web-rbac", "team-a", Map.of("app", "web-rbac"));
    denyPathSubstring = "/namespaces/team-a/services";

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/deployments/team-a/web-rbac/expose"),
            Map.of("port", 80),
            JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody().get("error").asString())
        .contains("RBAC denied by test");
  }

  // ------------------------------------------------------------------ create

  private ResponseEntity<JsonNode> createRequest(String ns, Map<String, Object> body) {
    return rest.postForEntity(
        url("/api/clusters/ctx/namespaces/" + ns + "/create"), body, JsonNode.class);
  }

  /**
   * REQ-910 gate: the deployment generator builds a minimal Deployment —
   * {@code app=name} selector/template labels, one container with the
   * requested image, requested replicas — and POSTs it server-side.
   */
  @Test
  void create_deployment_generates_minimal_manifest() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of(
                "kind", "deployment",
                "name", "web-gen",
                "params", Map.of("image", "nginx:1.27", "replicas", 2)));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("create 2xx (body: %s)", response.getBody())
        .isTrue();

    List<RecordedRequest> posts =
        requestsTo("POST", "/apis/apps/v1/namespaces/team-a/deployments");
    assertThat(posts).as("a POST reached the deployments endpoint").isNotEmpty();
    JsonNode sent = bodyOf(posts.get(posts.size() - 1));
    assertThat(sent.at("/spec/template/spec/containers/0/image").asString())
        .isEqualTo("nginx:1.27");
    assertThat(sent.at("/spec/replicas").asInt()).isEqualTo(2);

    Deployment created =
        adminClient.apps().deployments().inNamespace("team-a").withName("web-gen").get();
    assertThat(created).isNotNull();
    assertThat(created.getSpec().getReplicas()).isEqualTo(2);
    assertThat(created.getSpec().getSelector().getMatchLabels()).containsEntry("app", "web-gen");
    assertThat(created.getSpec().getTemplate().getSpec().getContainers().get(0).getImage())
        .isEqualTo("nginx:1.27");
  }

  @Test
  void create_service_generates_minimal_manifest() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of(
                "kind", "service",
                "name", "svc-gen",
                "params", Map.of("port", 8080)));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("create 2xx (body: %s)", response.getBody())
        .isTrue();

    Service created =
        adminClient.services().inNamespace("team-a").withName("svc-gen").get();
    assertThat(created).isNotNull();
    assertThat(created.getSpec().getPorts().get(0).getPort()).isEqualTo(8080);
    assertThat(created.getSpec().getPorts().get(0).getTargetPort().getIntVal())
        .isEqualTo(8080);
  }

  @Test
  void create_configmap_carries_data() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of(
                "kind", "configmap",
                "name", "cm-gen",
                "params", Map.of("data", Map.of("k1", "v1", "k2", "v2"))));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("create 2xx (body: %s)", response.getBody())
        .isTrue();

    ConfigMap created =
        adminClient.configMaps().inNamespace("team-a").withName("cm-gen").get();
    assertThat(created).isNotNull();
    assertThat(created.getData()).containsEntry("k1", "v1").containsEntry("k2", "v2");
  }

  @Test
  void create_secret_carries_stringData() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of(
                "kind", "secret",
                "name", "sec-gen",
                "params", Map.of("stringData", Map.of("token", "s3cret"))));

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("create 2xx (body: %s)", response.getBody())
        .isTrue();

    Secret created = adminClient.secrets().inNamespace("team-a").withName("sec-gen").get();
    assertThat(created).isNotNull();
    assertThat(created.getStringData()).containsEntry("token", "s3cret");
  }

  @Test
  void create_unknown_generator_kind_400() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of("kind", "ingress", "name", "x", "params", Map.of()));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void create_deployment_missing_image_400() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of("kind", "deployment", "name", "noimg", "params", Map.of("replicas", 1)));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
    assertThat(
            adminClient.apps().deployments().inNamespace("team-a").withName("noimg").get())
        .as("rejected create must not reach the API server")
        .isNull();
  }

  @Test
  void create_service_missing_port_400() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a", Map.of("kind", "service", "name", "noport", "params", Map.of()));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @Test
  void create_missing_name_400() {
    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of("kind", "configmap", "params", Map.of("data", Map.of("a", "b"))));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  @Test
  void create_existing_object_conflicts() {
    createRequest(
        "team-a",
        Map.of(
            "kind", "configmap",
            "name", "cm-dupe",
            "params", Map.of("data", Map.of("a", "b"))));
    await(
        "configmap cm-dupe retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.configMaps().inNamespace("team-a").withName("cm-dupe").get() != null);

    ResponseEntity<JsonNode> response =
        createRequest(
            "team-a",
            Map.of(
                "kind", "configmap",
                "name", "cm-dupe",
                "params", Map.of("data", Map.of("a", "b"))));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void create_unknown_context_404() {
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url("/api/clusters/ghost/namespaces/team-a/create"),
            Map.of("kind", "configmap", "name", "x", "params", Map.of("data", Map.of())),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
