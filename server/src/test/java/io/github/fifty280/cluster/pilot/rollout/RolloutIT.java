package io.github.fifty280.cluster.pilot.rollout;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.apps.ControllerRevision;
import io.fabric8.kubernetes.api.model.apps.ControllerRevisionBuilder;
import io.fabric8.kubernetes.api.model.apps.DaemonSetBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.ReplicaSet;
import io.fabric8.kubernetes.api.model.apps.ReplicaSetBuilder;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSetBuilder;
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
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-904 — the rollout endpoints. Wire-level gates against the mock API
 * server: {@code status} extracts the workload's conditions and computes
 * kubectl's convergence flag; {@code history} orders owned ReplicaSet /
 * ControllerRevision history ascending; {@code pause|resume} merge-patch
 * {@code spec.paused}; {@code undo} merge-patches {@code spec.template} back
 * to the target revision's pod template. Bad kinds are 400, missing objects
 * and absent history are 404.
 *
 * <p>The mutation-policy gate (read-only / protected-locked denials) is
 * covered by {@code MutationPolicyIT} — these tests connect OPEN so the
 * requests reach the cluster.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class RolloutIT {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static KubernetesMockServer cluster;

  /** Every request the mock API server received, drained in the background. */
  private static final ConcurrentLinkedQueue<RecordedRequest> REQUESTS =
      new ConcurrentLinkedQueue<>();

  /** Request bodies keyed {@code "METHOD path"} — the queue's copies are already drained. */
  private static final Map<String, String> REQUEST_BODIES = new ConcurrentHashMap<>();
  private static Thread requestDrainer;

  /** Snapshots each request body via the non-destructive {@code getBytes()}, then delegates. */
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
    requestDrainer = new Thread(RolloutIT::drainRequests, "rollout-request-drainer");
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
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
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

  private String rolloutUrl(String kind, String ns, String name, String verb) {
    return "/api/clusters/ctx/rollout/" + kind + "/" + ns + "/" + name + "/" + verb;
  }

  // ------------------------------------------------------------------ fixtures

  /** A deployment whose status mirrors a fully rolled-out spec. */
  private Deployment createDeployment(
      String name, String ns, int replicas, String image, long generation) {
    Deployment deployment =
        new DeploymentBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .withGeneration(generation)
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
            .withImage(image)
            .endContainer()
            .endSpec()
            .endTemplate()
            .endSpec()
            .withNewStatus()
            .withObservedGeneration(generation)
            .withReplicas(replicas)
            .withUpdatedReplicas(replicas)
            .withReadyReplicas(replicas)
            .withAvailableReplicas(replicas)
            .addNewCondition()
            .withType("Available")
            .withStatus("True")
            .withReason("MinimumReplicasAvailable")
            .withMessage("Deployment has minimum availability.")
            .endCondition()
            .addNewCondition()
            .withType("Progressing")
            .withStatus("True")
            .withReason("NewReplicaSetAvailable")
            .withMessage("ReplicaSet has successfully progressed.")
            .endCondition()
            .endStatus()
            .build();
    adminClient.apps().deployments().inNamespace(ns).resource(deployment).create();
    await(
        "deployment " + name + " retrievable",
        Duration.ofSeconds(10),
        () ->
            adminClient
                    .apps()
                    .deployments()
                    .inNamespace(ns)
                    .withName(name)
                    .get()
                != null);
    return adminClient.apps().deployments().inNamespace(ns).withName(name).get();
  }

  /** A revision-history ReplicaSet owned by {@code owner}, carrying {@code image} in its pod template. */
  private void createHistoryReplicaSet(
      String name,
      String ns,
      Deployment owner,
      long revision,
      String image,
      String changeCause) {
    ReplicaSet rs =
        new ReplicaSetBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .addToAnnotations(
                "deployment.kubernetes.io/revision", Long.toString(revision))
            .addToAnnotations("kubernetes.io/change-cause", changeCause)
            .addNewOwnerReference()
            .withApiVersion("apps/v1")
            .withKind("Deployment")
            .withName(owner.getMetadata().getName())
            .withUid(owner.getMetadata().getUid())
            .withController(true)
            .endOwnerReference()
            .endMetadata()
            .withNewSpec()
            .withReplicas(0)
            .withNewSelector()
            .addToMatchLabels("app", owner.getMetadata().getName())
            .endSelector()
            .withNewTemplate()
            .withNewMetadata()
            .addToLabels("app", owner.getMetadata().getName())
            // A revision-marker label: the mock's JsonNode merge doesn't
            // replace arrays, so container-image live asserts can't observe
            // the rolled-back template — a newly added label can.
            .addToLabels("history-revision", Long.toString(revision))
            .addToAnnotations(
                "deployment.kubernetes.io/revision", Long.toString(revision))
            .endMetadata()
            .withNewSpec()
            .addNewContainer()
            .withName("c")
            .withImage(image)
            .endContainer()
            .endSpec()
            .endTemplate()
            .endSpec()
            .build();
    adminClient.apps().replicaSets().inNamespace(ns).resource(rs).create();
  }

  private StatefulSet createStatefulSet(String name, String ns, int replicas) {
    StatefulSet sts =
        new StatefulSetBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .withGeneration(1L)
            .endMetadata()
            .withNewSpec()
            .withServiceName(name)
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
            .withImage("nginx:1.16")
            .endContainer()
            .endSpec()
            .endTemplate()
            .endSpec()
            .withNewStatus()
            .withObservedGeneration(1L)
            .withReplicas(replicas)
            .withUpdatedReplicas(replicas)
            .withReadyReplicas(replicas)
            .withCurrentRevision(name + "-current")
            .withUpdateRevision(name + "-current")
            .endStatus()
            .build();
    adminClient.apps().statefulSets().inNamespace(ns).resource(sts).create();
    await(
        "statefulset " + name + " retrievable",
        Duration.ofSeconds(10),
        () ->
            adminClient
                    .apps()
                    .statefulSets()
                    .inNamespace(ns)
                    .withName(name)
                    .get()
                != null);
    return adminClient.apps().statefulSets().inNamespace(ns).withName(name).get();
  }

  private void createControllerRevision(
      String name, String ns, HasMetadata owner, long revision) {
    ControllerRevision cr =
        new ControllerRevisionBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(ns)
            .addNewOwnerReference()
            .withApiVersion("apps/v1")
            .withKind(owner.getKind() != null ? owner.getKind() : "StatefulSet")
            .withName(owner.getMetadata().getName())
            .withUid(owner.getMetadata().getUid())
            .withController(true)
            .endOwnerReference()
            .endMetadata()
            .withRevision(revision)
            .build();
    adminClient.apps().controllerRevisions().inNamespace(ns).resource(cr).create();
  }

  private Deployment deployment(String name, String ns) {
    return adminClient.apps().deployments().inNamespace(ns).withName(name).get();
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

  // ------------------------------------------------------------------ status

  /**
   * REQ-904.1 gate: status extracts the workload's conditions verbatim and
   * reports convergence — updated == desired, old replicas drained, all ready.
   */
  @Test
  void status_reports_conditions_and_convergence() {
    createDeployment("web-status", "team-a", 3, "nginx:1.16", 1L);

    ResponseEntity<JsonNode> response =
        rest.getForEntity(url(rolloutUrl("deployments", "team-a", "web-status", "status")),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("status 2xx (body: %s)", response.getBody())
        .isTrue();
    JsonNode body = response.getBody();
    assertThat(body.get("complete").asBoolean()).isTrue();
    assertThat(body.get("updatedReplicas").asInt()).isEqualTo(3);
    assertThat(body.get("desired").asInt()).isEqualTo(3);
    assertThat(body.get("conditions")).hasSize(2);
    assertThat(body.get("conditions").get(0).get("type").asString()).isEqualTo("Available");
    assertThat(body.get("conditions").get(0).get("status").asString()).isEqualTo("True");
    assertThat(body.get("conditions").get(0).get("reason").asString())
        .isEqualTo("MinimumReplicasAvailable");
    assertThat(body.get("conditions").get(1).get("type").asString()).isEqualTo("Progressing");
  }

  /** A mid-rollout deployment (fewer updated than desired) reports complete=false. */
  @Test
  void status_reports_incomplete_rollout() {
    Deployment half =
        createDeployment("web-rolling", "team-a", 3, "nginx:1.16", 2L);
    half.getStatus().setUpdatedReplicas(1);
    half.getStatus().setReadyReplicas(1);
    half.getStatus().setAvailableReplicas(1);
    adminClient.apps().deployments().inNamespace("team-a").resource(half).update();

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(rolloutUrl("deployments", "team-a", "web-rolling", "status")), JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    JsonNode body = response.getBody();
    assertThat(body.get("complete").asBoolean()).isFalse();
    assertThat(body.get("updatedReplicas").asInt()).isEqualTo(1);
    assertThat(body.get("desired").asInt()).isEqualTo(3);
  }

  /** DaemonSet status uses desiredNumberScheduled/updatedNumberScheduled. */
  @Test
  void status_for_daemonset() {
    var ds =
        new DaemonSetBuilder()
            .withNewMetadata().withName("agent").withNamespace("team-a").withGeneration(1L)
            .endMetadata()
            .withNewSpec()
            .withNewSelector().addToMatchLabels("app", "agent").endSelector()
            .withNewTemplate()
            .withNewMetadata().addToLabels("app", "agent").endMetadata()
            .withNewSpec().addNewContainer().withName("c").withImage("agent:1").endContainer().endSpec()
            .endTemplate()
            .endSpec()
            .withNewStatus()
            .withObservedGeneration(1L)
            .withDesiredNumberScheduled(2)
            .withUpdatedNumberScheduled(2)
            .withNumberReady(2)
            .withCurrentNumberScheduled(2)
            .endStatus()
            .build();
    adminClient.apps().daemonSets().inNamespace("team-a").resource(ds).create();
    await(
        "daemonset agent retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.apps().daemonSets().inNamespace("team-a").withName("agent").get() != null);

    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(rolloutUrl("daemonsets", "team-a", "agent", "status")), JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("daemonset status 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("complete").asBoolean()).isTrue();
    assertThat(response.getBody().get("desired").asInt()).isEqualTo(2);
    assertThat(response.getBody().get("updatedReplicas").asInt()).isEqualTo(2);
  }

  // ------------------------------------------------------------------ history

  /**
   * REQ-904.2 gate: deployment history comes from owned ReplicaSets'
   * {@code deployment.kubernetes.io/revision} annotations, ordered ascending,
   * change-cause included.
   */
  @Test
  void history_orders_replicaset_revisions_ascending() {
    Deployment owner = createDeployment("web-hist", "team-a", 1, "nginx:1.16", 1L);
    // Create out of order on purpose — the endpoint must sort by revision.
    createHistoryReplicaSet("web-hist-rs2", "team-a", owner, 2L, "nginx:1.16", "image bump");
    createHistoryReplicaSet("web-hist-rs1", "team-a", owner, 1L, "nginx:1.14", "initial deploy");

    ResponseEntity<List<JsonNode>> response =
        rest.exchange(
            url(rolloutUrl("deployments", "team-a", "web-hist", "history")),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("history 2xx (body: %s)", response.getBody())
        .isTrue();
    List<JsonNode> revisions = response.getBody();
    assertThat(revisions).hasSize(2);
    assertThat(revisions.get(0).get("revision").asLong()).isEqualTo(1L);
    assertThat(revisions.get(0).get("name").asString()).isEqualTo("web-hist-rs1");
    assertThat(revisions.get(0).get("changeCause").asString()).isEqualTo("initial deploy");
    assertThat(revisions.get(1).get("revision").asLong()).isEqualTo(2L);
    assertThat(revisions.get(1).get("name").asString()).isEqualTo("web-hist-rs2");
  }

  /** StatefulSet history comes from owned ControllerRevisions. */
  @Test
  void history_for_statefulset_uses_controller_revisions() {
    StatefulSet owner = createStatefulSet("db", "team-a", 2);
    createControllerRevision("db-rev2", "team-a", owner, 2L);
    createControllerRevision("db-rev1", "team-a", owner, 1L);

    ResponseEntity<List<JsonNode>> response =
        rest.exchange(
            url(rolloutUrl("statefulsets", "team-a", "db", "history")),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("statefulset history 2xx (body: %s)", response.getBody())
        .isTrue();
    List<JsonNode> revisions = response.getBody();
    assertThat(revisions).hasSize(2);
    assertThat(revisions.get(0).get("revision").asLong()).isEqualTo(1L);
    assertThat(revisions.get(0).get("name").asString()).isEqualTo("db-rev1");
    assertThat(revisions.get(1).get("revision").asLong()).isEqualTo(2L);
  }

  // ------------------------------------------------------------------ pause/resume

  /** REQ-904.3 gate: pause issues a merge PATCH setting {@code spec.paused=true}. */
  @Test
  void pause_patches_spec_paused_true() {
    createDeployment("web-pause", "team-a", 1, "nginx:1.16", 1L);

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("deployments", "team-a", "web-pause", "pause")),
            null,
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("pause 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-pause");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/paused").asBoolean()).isTrue();

    assertThat(deployment("web-pause", "team-a").getSpec().getPaused()).isTrue();
  }

  /** REQ-904.3 gate: resume issues a merge PATCH setting {@code spec.paused=false}. */
  @Test
  void resume_patches_spec_paused_false() {
    Deployment paused = createDeployment("web-resume", "team-a", 1, "nginx:1.16", 1L);
    paused.getSpec().setPaused(true);
    adminClient.apps().deployments().inNamespace("team-a").resource(paused).update();

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("deployments", "team-a", "web-resume", "resume")),
            null,
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("resume 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-resume");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/paused").asBoolean()).isFalse();

    assertThat(deployment("web-resume", "team-a").getSpec().getPaused()).isFalse();
  }

  /** pause/resume are deployments-only — a StatefulSet is rejected 400. */
  @Test
  void pause_on_statefulset_rejected() {
    createStatefulSet("db-pause", "team-a", 1);
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("statefulsets", "team-a", "db-pause", "pause")),
            null,
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  // ------------------------------------------------------------------ undo

  /**
   * REQ-904.4 gate: undo with no body merge-patches {@code spec.template} back
   * to the previous revision's ReplicaSet pod template, and doesn't restamp
   * the revision bookkeeping annotation.
   */
  @Test
  void undo_rolls_back_to_previous_revisions_pod_template() {
    Deployment owner = createDeployment("web-undo", "team-a", 1, "nginx:1.16", 1L);
    owner.getMetadata().setAnnotations(
        Map.of("deployment.kubernetes.io/revision", "2"));
    adminClient.apps().deployments().inNamespace("team-a").resource(owner).update();
    createHistoryReplicaSet("web-undo-rs1", "team-a", owner, 1L, "nginx:1.14", "initial");
    createHistoryReplicaSet("web-undo-rs2", "team-a", owner, 2L, "nginx:1.16", "bump");

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("deployments", "team-a", "web-undo", "undo")),
            null,
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("undo 2xx (body: %s)", response.getBody())
        .isTrue();
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-undo");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/template/spec/containers/0/image").asString())
        .as("undo re-applies revision-1's pod template (patch: %s)", sent)
        .isEqualTo("nginx:1.14");
    assertThat(
            sent
                .at("/spec/template/metadata/annotations/deployment.kubernetes.io~1revision")
                .isMissingNode())
        .as("the revision bookkeeping annotation is not restamped (patch: %s)", sent)
        .isTrue();

    // The wire patch is verified above; live, the mock's merge only adds new
    // fields, so assert the rolled-back template's marker label landed.
    assertThat(
            deployment("web-undo", "team-a")
                .getSpec()
                .getTemplate()
                .getMetadata()
                .getLabels()
                .get("history-revision"))
        .isEqualTo("1");
  }

  /** undo with an explicit {@code toRevision} targets that revision's template. */
  @Test
  void undo_to_explicit_revision() {
    Deployment owner = createDeployment("web-undo2", "team-a", 1, "nginx:1.18", 1L);
    createHistoryReplicaSet("web-undo2-rs1", "team-a", owner, 1L, "nginx:1.14", "initial");
    createHistoryReplicaSet("web-undo2-rs3", "team-a", owner, 3L, "nginx:1.18", "bump again");

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("deployments", "team-a", "web-undo2", "undo")),
            Map.of("toRevision", 1),
            JsonNode.class);

    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("undo(toRevision) 2xx (body: %s)", response.getBody())
        .isTrue();

    List<RecordedRequest> patches =
        requestsTo("PATCH", "/apis/apps/v1/namespaces/team-a/deployments/web-undo2");
    assertThat(patches).isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/template/spec/containers/0/image").asString())
        .isEqualTo("nginx:1.14");
  }

  /** undo with no recorded ReplicaSet history is a 404, not a silent no-op. */
  @Test
  void undo_without_history_is_404() {
    createDeployment("web-nohist", "team-a", 1, "nginx:1.16", 1L);

    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("deployments", "team-a", "web-nohist", "undo")),
            Map.of(),
            JsonNode.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** undo on a non-deployment is rejected 400. */
  @Test
  void undo_on_statefulset_rejected() {
    createStatefulSet("db-undo", "team-a", 1);
    ResponseEntity<JsonNode> response =
        rest.postForEntity(
            url(rolloutUrl("statefulsets", "team-a", "db-undo", "undo")),
            Map.of(),
            JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
  }

  // ------------------------------------------------------------------ errors

  /** A registered-but-not-rollable kind (pods) is 400, on reads too. */
  @Test
  void status_on_unsupported_kind_is_400() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(rolloutUrl("pods", "team-a", "pod-1", "status")), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** An unregistered kind spelling is 404 (unknown kind). */
  @Test
  void status_on_unknown_kind_is_404() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(rolloutUrl("frobnitzes", "team-a", "x", "status")), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** A missing object is 404. */
  @Test
  void status_on_missing_object_is_404() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url(rolloutUrl("deployments", "team-a", "ghost", "status")), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().has("error")).isTrue();
  }

  /** An unconnected context is 404. */
  @Test
  void unknown_context_returns_404() {
    ResponseEntity<JsonNode> response =
        rest.getForEntity(
            url("/api/clusters/ghost/rollout/deployments/team-a/web/status"), JsonNode.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
