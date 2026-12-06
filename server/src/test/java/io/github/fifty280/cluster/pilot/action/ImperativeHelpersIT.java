package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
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
import java.net.URI;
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
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-905 — the kubectl imperative helpers on {@code ActionsController}.
 * Wire-level gates against the mock API server:
 *
 * <ul>
 *   <li>{@code PATCH …/labels|annotations} issues a merge patch
 *       {@code {"metadata":{<field>:{…}}}} where a {@code null} value
 *       removes the key (RFC 7386).
 *   <li>{@code POST …/set-image} issues a JSON patch {@code replace} on
 *       exactly the named pod-template container's {@code image} —
 *       siblings untouched; unsupported kinds and unknown containers are
 *       400.
 *   <li>{@code POST …/autoscale} creates an {@code autoscaling/v2} HPA
 *       targeting the object; a second attempt mirrors the API server's
 *       409.
 *   <li>{@code GET …/wait?for=condition=Ready&timeout=} answers 200 once
 *       the condition is True, 504 on deadline, 400 on a malformed
 *       {@code for}.
 * </ul>
 *
 * <p>The policy gate itself (read-only / protected-locked denials) is
 * covered by {@code MutationPolicyIT} — these tests connect OPEN so the
 * helpers actually reach the cluster. {@code wait} is a GET and rides no
 * policy at all.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ImperativeHelpersIT {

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
   * then delegates to the real CRUD dispatcher (same pattern as {@code
   * ActionServiceIT}).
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
    requestDrainer = new Thread(ImperativeHelpersIT::drainRequests, "helpers-request-drainer");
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

  private KubernetesClient admin;

  @BeforeEach
  void connectCluster() {
    admin = cluster.createClient();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    admin.close();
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

  private ResponseEntity<JsonNode> patch(String kind, String ns, String name, String action,
      Object body) {
    return rest.exchange(
        url(actionUrl(kind, ns, name, action)),
        HttpMethod.PATCH,
        new HttpEntity<>(body),
        JsonNode.class);
  }

  private ResponseEntity<JsonNode> post(String kind, String ns, String name, String action,
      Object body) {
    return rest.postForEntity(url(actionUrl(kind, ns, name, action)), body, JsonNode.class);
  }

  private ResponseEntity<JsonNode> get(String path) {
    return rest.exchange(URI.create(url(path)), HttpMethod.GET, null, JsonNode.class);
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

  private void configMap(String name, Map<String, String> labels,
      Map<String, String> annotations) {
    admin
        .configMaps()
        .inNamespace("team-a")
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace("team-a")
                .withLabels(labels)
                .withAnnotations(annotations)
                .endMetadata()
                .addToData("k", "v")
                .build())
        .create();
  }

  private void deployment(String name, int replicas, String... containerNames) {
    List<Container> containers =
        java.util.Arrays.stream(containerNames)
            .map(
                c ->
                    new ContainerBuilder()
                        .withName(c)
                        .withImage("nginx:" + c)
                        .withImagePullPolicy("IfNotPresent")
                        .build())
            .toList();
    Deployment deployment =
        new DeploymentBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace("team-a")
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
            .addAllToContainers(containers)
            .endSpec()
            .endTemplate()
            .endSpec()
            .build();
    admin.apps().deployments().inNamespace("team-a").resource(deployment).create();
    await(
        "deployment " + name + " retrievable",
        Duration.ofSeconds(10),
        () ->
            admin.apps().deployments().inNamespace("team-a").withName(name).get() != null);
  }

  private Deployment deployment(String name) {
    return admin.apps().deployments().inNamespace("team-a").withName(name).get();
  }

  // ------------------------------------------------------------------ labels

  /**
   * REQ-905.1 — the wire PATCH is a JSON merge patch on
   * {@code metadata.labels}: an added key arrives, a {@code null} value
   * removes the key upstream.
   */
  @Test
  void labels_merge_patch_carries_null_removals() {
    configMap("cm-labels", new LinkedHashMap<>(Map.of("keep", "1", "drop", "2")), null);

    Map<String, Object> labels = new LinkedHashMap<>();
    labels.put("added", "3");
    labels.put("drop", null);
    ResponseEntity<JsonNode> response =
        patch("configmaps", "team-a", "cm-labels", "labels", Map.of("labels", labels));

    assertThat(response.getStatusCode())
        .as("labels 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/api/v1/namespaces/team-a/configmaps/cm-labels");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    RecordedRequest last = patches.get(patches.size() - 1);
    assertThat(last.getHeader("Content-Type"))
        .as("merge patch content type")
        .contains("merge-patch+json");
    JsonNode sent = bodyOf(last);
    assertThat(sent.at("/metadata/labels/added").asString()).isEqualTo("3");
    assertThat(sent.at("/metadata/labels/drop").isNull())
        .as("a null value travels in the merge patch so the server removes the key (patch: %s)",
            sent)
        .isTrue();

    // Live state: the added label landed; the dropped key is absent-or-null
    // (the CRUD mock's tree-merge keeps a NullNode where a real API server
    // would drop the key — the wire contract is the merge patch itself).
    var live = admin.configMaps().inNamespace("team-a").withName("cm-labels").get();
    assertThat(live.getMetadata().getLabels())
        .containsEntry("keep", "1")
        .containsEntry("added", "3");
    JsonNode raw = JSON.valueToTree(live);
    assertThat(raw.at("/metadata/labels/drop").isMissingNode()
            || raw.at("/metadata/labels/drop").isNull())
        .as("label 'drop' removed (labels: %s)", raw.at("/metadata/labels"))
        .isTrue();
  }

  @Test
  void labels_missing_body_is_400() {
    configMap("cm-labels-400", null, null);
    ResponseEntity<JsonNode> response =
        patch("configmaps", "team-a", "cm-labels-400", "labels", null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  // -------------------------------------------------------------- annotations

  /** REQ-905.2 — the same merge-patch contract on {@code metadata.annotations}. */
  @Test
  void annotations_merge_patch_carries_null_removals() {
    configMap(
        "cm-annot",
        null,
        new LinkedHashMap<>(Map.of("keep", "1", "drop", "2")));

    Map<String, Object> annotations = new LinkedHashMap<>();
    annotations.put("added", "3");
    annotations.put("drop", null);
    ResponseEntity<JsonNode> response =
        patch(
            "configmaps", "team-a", "cm-annot", "annotations",
            Map.of("annotations", annotations));

    assertThat(response.getStatusCode())
        .as("annotations 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/api/v1/namespaces/team-a/configmaps/cm-annot");
    assertThat(patches).isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/metadata/annotations/added").asString()).isEqualTo("3");
    assertThat(sent.at("/metadata/annotations/drop").isNull()).isTrue();

    var live = admin.configMaps().inNamespace("team-a").withName("cm-annot").get();
    assertThat(live.getMetadata().getAnnotations())
        .containsEntry("keep", "1")
        .containsEntry("added", "3");
    JsonNode raw = JSON.valueToTree(live);
    assertThat(raw.at("/metadata/annotations/drop").isMissingNode()
            || raw.at("/metadata/annotations/drop").isNull())
        .as("annotation 'drop' removed")
        .isTrue();
  }

  // --------------------------------------------------------------- set-image

  /**
   * REQ-905.3 — set-image issues a JSON patch {@code replace} on exactly the
   * named pod-template container (index resolved from the live object), so
   * sibling containers keep image and fields.
   */
  @Test
  void set_image_json_patches_the_named_container() {
    deployment("web-img", 1, "sidecar", "app");

    ResponseEntity<JsonNode> response =
        post(
            "deployments", "team-a", "web-img", "set-image",
            Map.of("container", "app", "image", "nginx:1.25"));

    assertThat(response.getStatusCode())
        .as("set-image 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-img");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    RecordedRequest last = patches.get(patches.size() - 1);
    assertThat(last.getHeader("Content-Type"))
        .as("JSON patch content type")
        .contains("json-patch+json");
    JsonNode sent = bodyOf(last);
    assertThat(sent.isArray()).as("RFC 6902 patch array (patch: %s)", sent).isTrue();
    JsonNode op = sent.get(0);
    assertThat(op.get("op").asString()).isEqualTo("replace");
    assertThat(op.get("path").asString())
        .isEqualTo("/spec/template/spec/containers/1/image");
    assertThat(op.get("value").asString()).isEqualTo("nginx:1.25");

    Deployment live = deployment("web-img");
    var containers = live.getSpec().getTemplate().getSpec().getContainers();
    assertThat(containers.get(1).getName()).isEqualTo("app");
    assertThat(containers.get(1).getImage()).isEqualTo("nginx:1.25");
    assertThat(containers.get(0).getImage())
        .as("the sibling container is untouched")
        .isEqualTo("nginx:sidecar");
    assertThat(containers.get(1).getImagePullPolicy())
        .as("other fields on the patched container survive")
        .isEqualTo("IfNotPresent");
  }

  /** Pods carry no pod template — 400. */
  @Test
  void set_image_on_unsupported_kind_rejected() {
    ResponseEntity<JsonNode> response =
        post(
            "pods", "team-a", "pod-1", "set-image",
            Map.of("container", "c", "image", "img"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** A container name absent from the pod template — 400, never patched. */
  @Test
  void set_image_unknown_container_rejected() {
    deployment("web-img-bad", 1, "app");
    ResponseEntity<JsonNode> response =
        post(
            "deployments", "team-a", "web-img-bad", "set-image",
            Map.of("container", "ghost", "image", "nginx:1.25"));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().get("error").asString()).contains("ghost");
  }

  // --------------------------------------------------------------- autoscale

  /**
   * REQ-905.4 — autoscale POSTs an {@code autoscaling/v2} HPA named after
   * and targeting the object; a second attempt mirrors the server's 409.
   */
  @Test
  void autoscale_creates_v2_hpa_then_conflicts() {
    deployment("web-hpa", 1, "app");

    ResponseEntity<JsonNode> response =
        post(
            "deployments", "team-a", "web-hpa", "autoscale",
            Map.of("min", 1, "max", 5, "cpuPercent", 80));

    assertThat(response.getStatusCode())
        .as("autoscale 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> creates =
        requestsTo("POST", "/apis/autoscaling/v2/namespaces/team-a/horizontalpodautoscalers");
    assertThat(creates)
        .as("an autoscaling/v2 HPA create reached the API server")
        .isNotEmpty();
    JsonNode sent = bodyOf(creates.get(creates.size() - 1));
    assertThat(sent.at("/metadata/name").asString()).isEqualTo("web-hpa");
    assertThat(sent.at("/metadata/namespace").asString()).isEqualTo("team-a");
    assertThat(sent.at("/spec/scaleTargetRef/apiVersion").asString()).isEqualTo("apps/v1");
    assertThat(sent.at("/spec/scaleTargetRef/kind").asString()).isEqualTo("Deployment");
    assertThat(sent.at("/spec/scaleTargetRef/name").asString()).isEqualTo("web-hpa");
    assertThat(sent.at("/spec/minReplicas").asInt()).isEqualTo(1);
    assertThat(sent.at("/spec/maxReplicas").asInt()).isEqualTo(5);
    assertThat(
            sent.at("/spec/metrics/0/resource/target/averageUtilization").asInt())
        .isEqualTo(80);
    assertThat(sent.at("/spec/metrics/0/resource/name").asString()).isEqualTo("cpu");

    // The HPA is retrievable live…
    await(
        "hpa web-hpa retrievable",
        Duration.ofSeconds(10),
        () ->
            admin
                    .autoscaling()
                    .v2()
                    .horizontalPodAutoscalers()
                    .inNamespace("team-a")
                    .withName("web-hpa")
                    .get()
                != null);

    // …and a second autoscale hits the name clash — the server's 409 mirrored.
    ResponseEntity<JsonNode> conflict =
        post(
            "deployments", "team-a", "web-hpa", "autoscale",
            Map.of("min", 1, "max", 5));
    assertThat(conflict.getStatusCode())
        .as("second autoscale -> 409 (body: %s)", conflict.getBody())
        .isEqualTo(HttpStatus.CONFLICT);
    assertThat(conflict.getBody().get("success").asBoolean()).isFalse();
    assertThat(conflict.getBody().get("status").asInt()).isEqualTo(409);
  }

  /** A ConfigMap has no autoscale semantic — 400. */
  @Test
  void autoscale_on_unsupported_kind_rejected() {
    ResponseEntity<JsonNode> response =
        post(
            "configmaps", "team-a", "cm", "autoscale",
            Map.of("min", 1, "max", 5));
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  @Test
  void autoscale_invalid_bounds_rejected() {
    deployment("web-hpa-bad", 1, "app");
    for (Map<String, Integer> body :
        List.of(Map.of("min", 3, "max", 1), Map.of("max", 0), Map.of("min", 1, "max", 5, "cpuPercent", 0))) {
      ResponseEntity<JsonNode> response =
          post("deployments", "team-a", "web-hpa-bad", "autoscale", body);
      assertThat(response.getStatusCode())
          .as("autoscale %s -> 400", body)
          .isEqualTo(HttpStatus.BAD_REQUEST);
    }
  }

  // -------------------------------------------------------------------- wait

  private void pod(String name, boolean ready) {
    var builder = new PodBuilder()
        .withNewMetadata()
        .withName(name)
        .withNamespace("team-a")
        .endMetadata()
        .withNewSpec()
        .addNewContainer()
        .withName("c")
        .withImage("img")
        .endContainer()
        .endSpec();
    if (ready) {
      builder
          .withNewStatus()
          .addNewCondition()
          .withType("Ready")
          .withStatus("True")
          .endCondition()
          .endStatus();
    }
    admin.pods().inNamespace("team-a").resource(builder.build()).create();
  }

  /** REQ-905.5 — a condition already True answers 200 immediately. */
  @Test
  void wait_condition_met_returns_200() {
    pod("pod-ready", true);

    ResponseEntity<JsonNode> response =
        get(actionUrl("pods", "team-a", "pod-ready", "wait") + "?for=condition=Ready&timeout=5s");

    assertThat(response.getStatusCode())
        .as("wait met -> 200 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();
    assertThat(response.getBody().get("action").asString()).isEqualTo("wait");
  }

  /** An unmet condition expires the deadline — 504. */
  @Test
  void wait_unmet_condition_returns_504() {
    pod("pod-stuck", false);

    ResponseEntity<JsonNode> response =
        get(actionUrl("pods", "team-a", "pod-stuck", "wait") + "?for=condition=Ready&timeout=1s");

    assertThat(response.getStatusCode())
        .as("wait unmet -> 504 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.GATEWAY_TIMEOUT);
    assertThat(response.getBody().get("success").asBoolean()).isFalse();
    assertThat(response.getBody().get("status").asInt()).isEqualTo(504);
  }

  /** Malformed {@code for} specs are 400, never a poll. */
  @Test
  void wait_malformed_for_returns_400() {
    pod("pod-bad-for", true);
    String base = actionUrl("pods", "team-a", "pod-bad-for", "wait");
    for (String query :
        List.of("for=delete", "for=jsonpath%3D%7B.spec%7D", "for=condition=")) {
      ResponseEntity<JsonNode> response = get(base + "?" + query + "&timeout=1s");
      assertThat(response.getStatusCode())
          .as("wait?%s -> 400 (body: %s)", query, response.getBody())
          .isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(response.getBody().has("error")).isTrue();
    }
    // A missing `for` entirely is the same 400.
    ResponseEntity<JsonNode> missing = get(base + "?timeout=1s");
    assertThat(missing.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(missing.getBody().has("error")).isTrue();
  }

  /** A bad timeout string is 400, not a silent default. */
  @Test
  void wait_malformed_timeout_returns_400() {
    pod("pod-bad-timeout", true);
    ResponseEntity<JsonNode> response =
        get(
            actionUrl("pods", "team-a", "pod-bad-timeout", "wait")
                + "?for=condition=Ready&timeout=junk");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }
}
