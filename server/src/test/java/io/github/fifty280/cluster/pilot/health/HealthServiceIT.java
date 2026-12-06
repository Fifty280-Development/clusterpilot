package io.github.fifty280.cluster.pilot.health;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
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
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-013.1 — the per-cluster health summary served from the informer cache:
 * failing pods, broken/unavailable deployments and warning events, each item
 * attributed to its cluster and namespace; a healthy cluster yields empty
 * sections. {@code GET /api/clusters/{ctx}/health[?namespace=…]} — distinct
 * from the {@code /api/health} liveness probe.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class HealthServiceIT {

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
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

  private JsonNode health(String context, String namespace) {
    String path = "/api/clusters/" + context + "/health";
    if (namespace != null) {
      path += "?namespace=" + namespace;
    }
    ResponseEntity<JsonNode> response = rest.getForEntity(url(path), JsonNode.class);
    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET %s -> 2xx (body: %s)", path, response.getBody())
        .isTrue();
    return response.getBody();
  }

  private static JsonNode section(JsonNode summary, String category) {
    return StreamSupport.stream(summary.get("sections").spliterator(), false)
        .filter(s -> category.equals(s.get("category").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no section " + category + " in " + summary));
  }

  private static List<JsonNode> items(JsonNode summary, String category) {
    return StreamSupport.stream(section(summary, category).get("items").spliterator(), false)
        .toList();
  }

  private static JsonNode card(JsonNode summary, String kind) {
    return StreamSupport.stream(summary.get("kinds").spliterator(), false)
        .filter(c -> kind.equals(c.get("kind").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no kind card " + kind + " in " + summary));
  }

  /** Waits until a card reports the expected totals. */
  private JsonNode healthAwaitingCard(
      String namespace, String kind, long total, long unhealthy) {
    JsonNode[] summary = new JsonNode[1];
    await(
        kind + " card totals " + unhealthy + "/" + total,
        Duration.ofSeconds(15),
        () -> {
          summary[0] = health("ctx", namespace);
          JsonNode c = card(summary[0], kind);
          return c.get("total").asLong() == total
              && c.get("unhealthy").asLong() == unhealthy;
        });
    return summary[0];
  }

  private static JsonNode itemNamed(JsonNode summary, String category, String name) {
    return items(summary, category).stream()
        .filter(i -> name.equals(i.get("name").asString()))
        .findFirst()
        .orElseThrow(
            () -> new AssertionError("no " + category + " item named " + name + " in " + summary));
  }

  /** Waits until the endpoint reports the named item in the given section. */
  private JsonNode healthAwaitingItem(String namespace, String category, String name) {
    JsonNode[] summary = new JsonNode[1];
    await(
        "health item " + name + " in " + category,
        Duration.ofSeconds(15),
        () -> {
          summary[0] = health("ctx", namespace);
          return items(summary[0], category).stream()
              .anyMatch(i -> name.equals(i.get("name").asString()));
        });
    return summary[0];
  }

  // ------------------------------------------------------------------ tests

  @Test
  void failing_pod_attributed_to_cluster_and_namespace() {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("bad-pod")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .addNewContainerStatus()
                .withName("app")
                .withReady(false)
                .withNewState()
                .withNewWaiting()
                .withReason("CrashLoopBackOff")
                .withMessage("back-off 5m0s restarting failed container")
                .endWaiting()
                .endState()
                .endContainerStatus()
                .endStatus()
                .build())
        .create();
    adminClient
        .pods()
        .inNamespace("team-b")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("good-pod")
                .withNamespace("team-b")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .addNewContainerStatus()
                .withName("app")
                .withReady(true)
                .endContainerStatus()
                .endStatus()
                .build())
        .create();

    JsonNode summary = healthAwaitingItem(null, "failing-pods", "bad-pod");
    assertThat(summary.get("context").asString()).isEqualTo("ctx");

    JsonNode item = itemNamed(summary, "failing-pods", "bad-pod");
    assertThat(item.get("context").asString()).isEqualTo("ctx");
    assertThat(item.get("namespace").asString()).isEqualTo("team-a");
    assertThat(item.get("kind").asString()).isEqualTo("pods");
    assertThat(item.get("severity").asString()).isEqualTo("critical");
    assertThat(item.get("reason").asString()).contains("CrashLoopBackOff");

    assertThat(items(summary, "failing-pods").stream()
            .noneMatch(i -> "good-pod".equals(i.get("name").asString())))
        .as("healthy pod is not a health item")
        .isTrue();
  }

  @Test
  void unavailable_deployment_attributed_to_cluster_and_namespace() {
    adminClient
        .apps()
        .deployments()
        .inNamespace("team-b")
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName("broken")
                .withNamespace("team-b")
                .endMetadata()
                .withNewSpec()
                .withReplicas(3)
                .withNewSelector()
                .addToMatchLabels("app", "web")
                .endSelector()
                .withNewTemplate()
                .withNewMetadata()
                .addToLabels("app", "web")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .endTemplate()
                .endSpec()
                .withNewStatus()
                .withReplicas(3)
                .withReadyReplicas(0)
                .withAvailableReplicas(0)
                .withUnavailableReplicas(3)
                .endStatus()
                .build())
        .create();

    JsonNode summary = healthAwaitingItem(null, "broken-deployments", "broken");

    JsonNode item = itemNamed(summary, "broken-deployments", "broken");
    assertThat(item.get("context").asString()).isEqualTo("ctx");
    assertThat(item.get("namespace").asString()).isEqualTo("team-b");
    assertThat(item.get("kind").asString()).isEqualTo("deployments");
    assertThat(item.get("severity").asString()).isEqualTo("critical");
    assertThat(item.get("reason").asString()).isNotBlank();
  }

  @Test
  void warning_event_attributed_to_cluster_and_namespace() {
    adminClient
        .v1()
        .events()
        .inNamespace("team-a")
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName("warn-evt")
                .withNamespace("team-a")
                .endMetadata()
                .withType("Warning")
                .withReason("FailedScheduling")
                .withMessage("0/3 nodes are available")
                .withNewInvolvedObject()
                .withKind("Pod")
                .withName("bad-pod")
                .withNamespace("team-a")
                .endInvolvedObject()
                .build())
        .create();
    adminClient
        .v1()
        .events()
        .inNamespace("team-a")
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName("normal-evt")
                .withNamespace("team-a")
                .endMetadata()
                .withType("Normal")
                .withReason("Scheduled")
                .withMessage("successfully assigned")
                .build())
        .create();

    JsonNode summary = healthAwaitingItem(null, "warning-events", "warn-evt");

    JsonNode item = itemNamed(summary, "warning-events", "warn-evt");
    assertThat(item.get("context").asString()).isEqualTo("ctx");
    assertThat(item.get("namespace").asString()).isEqualTo("team-a");
    assertThat(item.get("kind").asString()).isEqualTo("events");
    assertThat(item.get("severity").asString()).isEqualTo("warning");
    assertThat(item.get("reason").asString()).isEqualTo("FailedScheduling");
    assertThat(item.get("message").asString()).contains("nodes are available");

    assertThat(items(summary, "warning-events").stream()
            .noneMatch(i -> "normal-evt".equals(i.get("name").asString())))
        .as("Normal events are not health items")
        .isTrue();
  }

  @Test
  void healthy_cluster_summary_has_empty_sections() {
    // The mock cluster is shared across tests — clear sibling-test leftovers
    // before asserting emptiness.
    adminClient
        .pods()
        .inAnyNamespace()
        .list()
        .getItems()
        .forEach(p -> adminClient.pods().inAnyNamespace().resource(p).delete());
    adminClient
        .apps()
        .deployments()
        .inAnyNamespace()
        .list()
        .getItems()
        .forEach(d -> adminClient.apps().deployments().inAnyNamespace().resource(d).delete());
    adminClient
        .v1()
        .events()
        .inAnyNamespace()
        .list()
        .getItems()
        .forEach(e -> adminClient.v1().events().inAnyNamespace().resource(e).delete());

    JsonNode summary = health("ctx", null);
    assertThat(summary.get("context").asString()).isEqualTo("ctx");
    for (String category :
        List.of("failing-pods", "broken-deployments", "warning-events")) {
      assertThat(items(summary, category))
          .as("%s is empty on a healthy cluster", category)
          .isEmpty();
    }
  }

  @Test
  void namespace_filter_narrows_summary_items() {
    for (String ns : List.of("team-a", "team-b")) {
      adminClient
          .pods()
          .inNamespace(ns)
          .resource(
              new PodBuilder()
                  .withNewMetadata()
                  .withName("bad-" + ns)
                  .withNamespace(ns)
                  .endMetadata()
                  .withNewSpec()
                  .addNewContainer()
                  .withName("app")
                  .withImage("nginx")
                  .endContainer()
                  .endSpec()
                  .withNewStatus()
                  .withPhase("Failed")
                  .endStatus()
                  .build())
          .create();
    }

    JsonNode summary = healthAwaitingItem("team-a", "failing-pods", "bad-team-a");
    assertThat(items(summary, "failing-pods"))
        .allSatisfy(i -> assertThat(i.get("namespace").asString()).isEqualTo("team-a"));
    assertThat(items(summary, "failing-pods").stream()
            .noneMatch(i -> "bad-team-b".equals(i.get("name").asString())))
        .as("other namespaces filtered out")
        .isTrue();
  }

  @Test
  void kind_cards_count_health_and_event_severities() {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("bad-pod")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Failed")
                .endStatus()
                .build())
        .create();
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("good-pod")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .endStatus()
                .build())
        .create();
    adminClient
        .apps()
        .deployments()
        .inNamespace("team-a")
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName("web")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .withReplicas(2)
                .endSpec()
                .withNewStatus()
                .withAvailableReplicas(0)
                .endStatus()
                .build())
        .create();
    adminClient
        .v1()
        .events()
        .inNamespace("team-a")
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName("pod-warn")
                .withNamespace("team-a")
                .endMetadata()
                .withType("Warning")
                .withReason("BackOff")
                .withNewInvolvedObject()
                .withKind("Pod")
                .withName("bad-pod")
                .withNamespace("team-a")
                .endInvolvedObject()
                .build())
        .create();
    adminClient
        .v1()
        .events()
        .inNamespace("team-a")
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName("pod-ok")
                .withNamespace("team-a")
                .endMetadata()
                .withType("Normal")
                .withReason("Pulled")
                .withNewInvolvedObject()
                .withKind("Pod")
                .withName("good-pod")
                .withNamespace("team-a")
                .endInvolvedObject()
                .build())
        .create();

    // Pods card: 2 total, 1 unhealthy, and its involvedObject event counts.
    JsonNode summary = healthAwaitingCard("team-a", "pods", 2, 1);
    JsonNode podsCard = card(summary, "pods");
    assertThat(podsCard.get("healthy").asLong()).isEqualTo(1);

    JsonNode podEvents = podsCard.get("eventsByType");
    assertThat(podEvents.get("Warning").asLong()).isEqualTo(1);
    assertThat(podEvents.get("Normal").asLong()).isEqualTo(1);

    // Deployments card: the scaled-but-unavailable deployment.
    JsonNode deployCard = card(summary, "deployments");
    assertThat(deployCard.get("total").asLong()).isEqualTo(1);
    assertThat(deployCard.get("unhealthy").asLong()).isEqualTo(1);

    // Events card: the type histogram — warnings count as unhealthy.
    JsonNode eventsCard = card(summary, "events");
    assertThat(eventsCard.get("total").asLong()).isGreaterThanOrEqualTo(2);
    assertThat(eventsCard.get("eventsByType").get("Warning").asLong())
        .isGreaterThanOrEqualTo(1);
    assertThat(eventsCard.get("unhealthy").asLong())
        .isEqualTo(eventsCard.get("eventsByType").get("Warning").asLong());

    // Every scanned kind is present, even with zero resources.
    assertThat(
            StreamSupport.stream(summary.get("kinds").spliterator(), false)
                .map(c -> c.get("kind").asString())
                .toList())
        .contains(
            "pods",
            "deployments",
            "statefulsets",
            "daemonsets",
            "replicasets",
            "jobs",
            "cronjobs",
            "persistentvolumeclaims",
            "events");
  }

  @Test
  void unknown_context_returns_404() {
    ResponseEntity<String> response =
        rest.getForEntity(url("/api/clusters/nope/health"), String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }
}
