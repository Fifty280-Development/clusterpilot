package io.github.fifty280.cluster.pilot.node;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.NodeBuilder;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.StatusBuilder;
import io.fabric8.kubernetes.api.model.TaintBuilder;
import io.fabric8.kubernetes.api.model.policy.v1.PodDisruptionBudgetBuilder;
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
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-901 — node lifecycle endpoints against the mock API server:
 *
 * <ul>
 *   <li>cordon/uncordon issue a merge PATCH setting {@code spec.unschedulable};
 *   <li>drain cordons first, then POSTs policy/v1 Evictions for every
 *       non-DaemonSet pod (DaemonSet pods refuse or skip, mirror pods skip);
 *   <li>a PDB-blocked eviction (upstream 429) aggregates into 409 naming the
 *       blocking PodDisruptionBudgets; {@code force} deletes the pod instead;
 *   <li>taints merge-patches {@code spec.taints} and rejects a bad effect 400;
 *   <li>unknown node/context → 404 {@code {"error": …}}.
 * </ul>
 *
 * <p>The dispatcher fakes the eviction subresource the CRUD mock lacks: a
 * successful eviction deletes the pod (the real API server's observable
 * effect), while paths matching {@link #blockedEvictionSubstring} answer 429
 * {@code TooManyRequests} — the PDB-block response.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class NodeLifecycleIT {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static KubernetesMockServer cluster;

  /** Every request the mock API server received, in arrival order. */
  private static final ConcurrentLinkedQueue<RecordedRequest> REQUESTS =
      new ConcurrentLinkedQueue<>();

  /** Request bodies keyed {@code "METHOD path"} (same pattern as ActionServiceIT). */
  private static final Map<String, String> REQUEST_BODIES = new ConcurrentHashMap<>();

  private static Thread requestDrainer;

  /**
   * When non-null, an eviction POST whose path contains this substring is
   * rejected 429 — a PodDisruptionBudget block.
   */
  private static volatile String blockedEvictionSubstring;

  /** Eviction-aware dispatcher: evictions delete the pod or answer 429. */
  private static final class EvictionDispatcher extends Dispatcher {
    private final KubernetesCrudDispatcher delegate = new KubernetesCrudDispatcher();

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      byte[] body = request.getBody() == null ? new byte[0] : request.getBody().getBytes();
      if (body.length > 0) {
        REQUEST_BODIES.put(
            request.getMethod() + " " + request.getPath(),
            new String(body, StandardCharsets.UTF_8));
      }
      String path = request.getPath();
      if ("POST".equalsIgnoreCase(request.getMethod())
          && path != null
          && path.endsWith("/eviction")) {
        String blocked = blockedEvictionSubstring;
        if (blocked != null && path.contains(blocked)) {
          return statusResponse(
              429,
              "TooManyRequests",
              "Cannot evict pod as it would violate the pod's disruption budget.");
        }
        // A granted eviction removes the pod — the API server's effect.
        MockResponse deleted =
            delegate.handleDelete(path.substring(0, path.length() - "/eviction".length()));
        if (deleted.code() >= 400) {
          return deleted;
        }
        return statusResponse(200, "Success", "eviction granted");
      }
      return delegate.dispatch(request);
    }

    private static MockResponse statusResponse(int code, String reason, String message) {
      try {
        String json =
            JSON.writeValueAsString(
                new StatusBuilder()
                    .withStatus(code == 200 ? "Success" : "Failure")
                    .withMessage(message)
                    .withReason(reason)
                    .withCode(code)
                    .build());
        return new MockResponse()
            .setResponseCode(code)
            .addHeader("Content-Type", "application/json")
            .setBody(json);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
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
            new Context(), new MockWebServer(), new LinkedHashMap<>(), new EvictionDispatcher(),
            false);
    cluster.start();
    requestDrainer = new Thread(NodeLifecycleIT::drainRequests, "node-request-drainer");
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
    blockedEvictionSubstring = null;
    REQUESTS.clear();
    REQUEST_BODIES.clear();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
  }

  @AfterEach
  void tearDown() {
    blockedEvictionSubstring = null;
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

  private String nodeUrl(String name, String action) {
    return "/api/clusters/ctx/nodes/" + name + "/" + action;
  }

  // ------------------------------------------------------------- fixtures

  private void createNode(String name) {
    adminClient
        .nodes()
        .resource(new NodeBuilder().withNewMetadata().withName(name).endMetadata().build())
        .create();
    await(
        "node " + name + " retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.nodes().withName(name).get() != null);
  }

  private void createPod(String name, String namespace, String nodeName, Map<String, String> labels) {
    createPod(name, namespace, nodeName, labels, null, false);
  }

  private void createPod(
      String name,
      String namespace,
      String nodeName,
      Map<String, String> labels,
      String ownerKind,
      boolean mirror) {
    PodBuilder builder =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .endMetadata()
            .withNewSpec()
            .withNodeName(nodeName)
            .addNewContainer()
            .withName("c")
            .withImage("nginx:latest")
            .endContainer()
            .endSpec();
    var metadata = builder.editMetadata();
    if (ownerKind != null) {
      metadata.withOwnerReferences(
          new OwnerReferenceBuilder()
              .withApiVersion("apps/v1")
              .withKind(ownerKind)
              .withName("owner-" + name)
              .withUid("uid-" + name)
              .withController(true)
              .build());
    }
    if (mirror) {
      metadata.addToAnnotations("kubernetes.io/config.mirror", "mirror-" + name);
    }
    metadata.endMetadata();
    adminClient.pods().inNamespace(namespace).resource(builder.build()).create();
    await(
        "pod " + name + " retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.pods().inNamespace(namespace).withName(name).get() != null);
  }

  private Pod pod(String name, String namespace) {
    return adminClient.pods().inNamespace(namespace).withName(name).get();
  }

  // ------------------------------------------------------------ assertions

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

  private ResponseEntity<JsonNode> postNode(String name, String action, Object body) {
    return rest.postForEntity(url(nodeUrl(name, action)), body, JsonNode.class);
  }

  private ResponseEntity<JsonNode> patchNode(String name, String action, Object body) {
    return rest.exchange(
        url(nodeUrl(name, action)),
        HttpMethod.PATCH,
        new HttpEntity<>(body),
        JsonNode.class);
  }

  // ---------------------------------------------------------------- cordon

  /** REQ-901.1/901.2 gate: cordon/uncordon merge-patch spec.unschedulable. */
  @Test
  void cordonAndUncordon_patchUnschedulable() {
    createNode("node-cordon");

    ResponseEntity<JsonNode> cordon = postNode("node-cordon", "cordon", null);
    assertThat(cordon.getStatusCode()).as("cordon body: %s", cordon.getBody()).isEqualTo(HttpStatus.OK);
    assertThat(cordon.getBody().get("action").asString()).isEqualTo("cordon");

    List<RecordedRequest> patches = requestsTo("PATCH", "/api/v1/nodes/node-cordon");
    assertThat(patches).as("a PATCH request reached the API server").isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    assertThat(sent.at("/spec/unschedulable").asBoolean()).isTrue();
    assertThat(adminClient.nodes().withName("node-cordon").get().getSpec().getUnschedulable())
        .isTrue();

    ResponseEntity<JsonNode> uncordon = postNode("node-cordon", "uncordon", null);
    assertThat(uncordon.getStatusCode()).isEqualTo(HttpStatus.OK);

    List<RecordedRequest> patches2 = requestsTo("PATCH", "/api/v1/nodes/node-cordon");
    JsonNode sent2 = bodyOf(patches2.get(patches2.size() - 1));
    assertThat(sent2.at("/spec/unschedulable").asBoolean()).isFalse();
    assertThat(adminClient.nodes().withName("node-cordon").get().getSpec().getUnschedulable())
        .isFalse();
  }

  // ----------------------------------------------------------------- drain

  /**
   * REQ-901.3 gate: drain cordons first, then POSTs an Eviction for every
   * non-DaemonSet pod; DaemonSet-managed and mirror pods are skipped.
   */
  @Test
  void drain_cordonsThenEvicts_nonDaemonSetPods() {
    createNode("node-drain");
    createPod("pod-a", "team-a", "node-drain", Map.of("app", "a"));
    createPod("pod-ds", "team-a", "node-drain", Map.of("app", "ds"), "DaemonSet", false);
    createPod("pod-mirror", "team-a", "node-drain", Map.of("app", "m"), null, true);

    ResponseEntity<JsonNode> response =
        postNode(
            "node-drain",
            "drain",
            Map.of("ignoreDaemonSets", true, "gracePeriodSeconds", 5, "timeoutSeconds", 15));

    assertThat(response.getStatusCode())
        .as("drain 200 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("evicted").toString()).contains("team-a/pod-a");
    assertThat(response.getBody().get("skippedDaemonSetPods").toString())
        .contains("team-a/pod-ds");

    // cordon PATCH must precede every eviction POST.
    List<RecordedRequest> ordered =
        REQUESTS.stream()
            .filter(
                r ->
                    (r.getPath() != null)
                        && (("PATCH".equalsIgnoreCase(r.getMethod())
                                && r.getPath().endsWith("/api/v1/nodes/node-drain"))
                            || ("POST".equalsIgnoreCase(r.getMethod())
                                && r.getPath().endsWith("/eviction"))))
            .toList();
    assertThat(ordered).isNotEmpty();
    assertThat(ordered.get(0).getMethod()).isEqualTo("PATCH");
    assertThat(ordered.get(0).getPath()).endsWith("/api/v1/nodes/node-drain");
    assertThat(ordered.stream().skip(1))
        .allMatch(r -> "POST".equalsIgnoreCase(r.getMethod()));

    List<RecordedRequest> evictions =
        requestsTo("POST", "/namespaces/team-a/pods/pod-a/eviction");
    assertThat(evictions).as("policy/v1 Eviction POST for pod-a").isNotEmpty();
    JsonNode evictionBody = bodyOf(evictions.get(evictions.size() - 1));
    assertThat(evictionBody.at("/metadata/name").asString()).isEqualTo("pod-a");
    assertThat(evictionBody.at("/deleteOptions/gracePeriodSeconds").asLong()).isEqualTo(5);

    assertThat(requestsTo("POST", "/pods/pod-ds/eviction"))
        .as("DaemonSet pod is never evicted")
        .isEmpty();
    assertThat(requestsTo("POST", "/pods/pod-mirror/eviction"))
        .as("mirror pod is never evicted")
        .isEmpty();

    await(
        "pod-a removed by eviction",
        Duration.ofSeconds(10),
        () -> pod("pod-a", "team-a") == null);
    assertThat(pod("pod-ds", "team-a")).isNotNull();
    assertThat(pod("pod-mirror", "team-a")).isNotNull();
    assertThat(adminClient.nodes().withName("node-drain").get().getSpec().getUnschedulable())
        .isTrue();
  }

  /** DaemonSet-managed pods refuse the drain without ignoreDaemonSets. */
  @Test
  void drain_refusesDaemonSetPods() {
    createNode("node-ds");
    createPod("pod-ds2", "team-a", "node-ds", Map.of("app", "ds2"), "DaemonSet", false);

    ResponseEntity<JsonNode> response = postNode("node-ds", "drain", Map.of());

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(response.getBody().get("error").asString()).contains("DaemonSet");
    assertThat(requestsTo("POST", "/eviction")).isEmpty();
    assertThat(pod("pod-ds2", "team-a")).isNotNull();
  }

  /**
   * REQ-901.3 gate: a PDB-blocked eviction (upstream 429) aggregates into a
   * 409 naming the blocking PodDisruptionBudget.
   */
  @Test
  void drain_pdbBlock_aggregates409() {
    createNode("node-pdb");
    createPod("pod-blocked", "team-a", "node-pdb", Map.of("app", "web"));
    adminClient
        .policy()
        .v1()
        .podDisruptionBudget()
        .inNamespace("team-a")
        .resource(
            new PodDisruptionBudgetBuilder()
                .withNewMetadata()
                .withName("web-pdb")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .withMinAvailable(new io.fabric8.kubernetes.api.model.IntOrString("1"))
                .withNewSelector()
                .addToMatchLabels("app", "web")
                .endSelector()
                .endSpec()
                .build())
        .create();
    await(
        "web-pdb retrievable",
        Duration.ofSeconds(10),
        () ->
            adminClient
                    .policy()
                    .v1()
                    .podDisruptionBudget()
                    .inNamespace("team-a")
                    .withName("web-pdb")
                    .get()
                != null);
    blockedEvictionSubstring = "/pods/pod-blocked/eviction";

    ResponseEntity<JsonNode> response =
        postNode("node-pdb", "drain", Map.of("timeoutSeconds", 5));

    assertThat(response.getStatusCode())
        .as("PDB block surfaces as 409 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.CONFLICT);
    assertThat(response.getBody().get("error").asString()).contains("web-pdb");
    // The blocked pod must still exist — an eviction denial is not a delete.
    assertThat(pod("pod-blocked", "team-a")).isNotNull();
  }

  /** {@code force} deletes eviction-blocked pods directly after the grace period. */
  @Test
  void drain_forceDeletesBlockedPods() {
    createNode("node-force");
    createPod("pod-forced", "team-a", "node-force", Map.of("app", "forced"));
    blockedEvictionSubstring = "/pods/pod-forced/eviction";

    ResponseEntity<JsonNode> response =
        postNode(
            "node-force",
            "drain",
            Map.of("force", true, "gracePeriodSeconds", 2, "timeoutSeconds", 10));

    assertThat(response.getStatusCode())
        .as("forced drain 200 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("forceDeleted").toString()).contains("team-a/pod-forced");

    List<RecordedRequest> deletes =
        requestsTo("DELETE", "/namespaces/team-a/pods/pod-forced");
    assertThat(deletes).as("a DELETE request reached the API server").isNotEmpty();
    await(
        "pod-forced deleted",
        Duration.ofSeconds(10),
        () -> pod("pod-forced", "team-a") == null);
  }

  // ---------------------------------------------------------------- taints

  /** REQ-901.4 gate: taints merge-patches spec.taints with adds and removes. */
  @Test
  void taints_addsAndRemoves() {
    createNode("node-taint");
    // Seed an existing taint to be removed.
    adminClient
        .nodes()
        .withName("node-taint")
        .edit(
            n -> {
              if (n.getSpec() == null) {
                n.setSpec(new io.fabric8.kubernetes.api.model.NodeSpec());
              }
              n.getSpec()
                  .setTaints(
                      List.of(
                          new TaintBuilder()
                              .withKey("old")
                              .withValue("x")
                              .withEffect("NoExecute")
                              .build()));
              return n;
            });

    ResponseEntity<JsonNode> response =
        patchNode(
            "node-taint",
            "taints",
            Map.of(
                "add",
                    List.of(
                        Map.of("key", "dedicated", "value", "gpu", "effect", "NoSchedule")),
                "remove",
                    List.of(Map.of("key", "old", "effect", "NoExecute"))));

    assertThat(response.getStatusCode())
        .as("taints 200 (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);

    // The gate is the merge-patch payload — it carries the fully computed
    // replacement list. (The CRUD mock appends arrays under readerForUpdating
    // merge semantics, so the live taint list is not authoritative here.)
    List<RecordedRequest> patches = requestsTo("PATCH", "/api/v1/nodes/node-taint");
    assertThat(patches).isNotEmpty();
    JsonNode sent = bodyOf(patches.get(patches.size() - 1));
    JsonNode taints = sent.at("/spec/taints");
    assertThat(taints.isArray()).isTrue();
    assertThat(taints.toString()).contains("\"key\":\"dedicated\"");
    assertThat(taints.toString()).doesNotContain("\"key\":\"old\"");

    var live = adminClient.nodes().withName("node-taint").get().getSpec().getTaints();
    assertThat(live).anyMatch(t -> "dedicated".equals(t.getKey()) && "NoSchedule".equals(t.getEffect()));
  }

  /** An effect outside the Kubernetes set is rejected 400 — never reaches the cluster. */
  @Test
  void taints_invalidEffect_returns400() {
    createNode("node-taint-bad");

    ResponseEntity<JsonNode> response =
        patchNode(
            "node-taint-bad",
            "taints",
            Map.of("add", List.of(Map.of("key", "k", "effect", "Sometimes"))));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(response.getBody().get("error").asString()).contains("Sometimes");
    assertThat(requestsTo("PATCH", "/api/v1/nodes/node-taint-bad")).isEmpty();
  }

  // ---------------------------------------------------------------- errors

  /** Unknown node → 404 {"error": …}; unknown context → 404. */
  @Test
  void unknownNodeAndContext_return404() {
    ResponseEntity<JsonNode> missing = postNode("ghost-node", "cordon", null);
    assertThat(missing.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(missing.getBody().has("error")).isTrue();

    ResponseEntity<JsonNode> ghost =
        rest.postForEntity(
            url("/api/clusters/ghost/nodes/n1/cordon"), null, JsonNode.class);
    assertThat(ghost.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
