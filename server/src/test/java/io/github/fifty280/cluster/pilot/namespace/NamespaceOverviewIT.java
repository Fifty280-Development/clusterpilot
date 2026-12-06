package io.github.fifty280.cluster.pilot.namespace;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.LimitRangeBuilder;
import io.fabric8.kubernetes.api.model.NamespaceBuilder;
import io.fabric8.kubernetes.api.model.PersistentVolumeClaimBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ResourceQuotaBuilder;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.IngressBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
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
 * REQ-006.1 — the per-selected-namespace overview aggregation served from the
 * informer cache: name/context/status/age, labels/annotations, quota
 * used-vs-limit rows, limit-range summary, PVC status counts, health
 * indicators (failing pods, warning events, recent restarts) and
 * network/config counts. {@code GET
 * /api/clusters/{ctx}/namespaces/overview?namespaces=a,b} returns one DTO
 * entry per selected namespace.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class NamespaceOverviewIT {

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

  /** GET the overview endpoint; asserts 2xx and returns the entry array. */
  private JsonNode overview(String namespaces) {
    String path = "/api/clusters/ctx/namespaces/overview?namespaces=" + namespaces;
    ResponseEntity<JsonNode> response = rest.getForEntity(url(path), JsonNode.class);
    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET %s -> 2xx (body: %s)", path, response.getBody())
        .isTrue();
    return response.getBody();
  }

  /** Polls the endpoint until the entry for {@code ns} satisfies {@code cond}. */
  private JsonNode entryAwaiting(String namespaces, String ns, Predicate<JsonNode> cond) {
    JsonNode[] result = new JsonNode[1];
    await(
        "overview entry for " + ns,
        Duration.ofSeconds(15),
        () -> {
          result[0] = entry(overview(namespaces), ns);
          return result[0] != null && cond.test(result[0]);
        });
    return result[0];
  }

  private static JsonNode entry(JsonNode array, String name) {
    return StreamSupport.stream(array.spliterator(), false)
        .filter(e -> name.equals(e.get("name").asString()))
        .findFirst()
        .orElse(null);
  }

  private void createNamespace(String name, Map<String, String> labels) {
    adminClient
        .namespaces()
        .resource(
            new NamespaceBuilder()
                .withNewMetadata()
                .withName(name)
                .withLabels(labels)
                .withAnnotations(Map.of("owner", "platform"))
                .endMetadata()
                .withNewStatus()
                .withPhase("Active")
                .endStatus()
                .build())
        .create();
  }

  // ------------------------------------------------------------------ tests

  @Test
  void fixture_namespace_aggregates_all_overview_fields() {
    createNamespace("ns-fix", Map.of("team", "a"));

    adminClient
        .resourceQuotas()
        .inNamespace("ns-fix")
        .resource(
            new ResourceQuotaBuilder()
                .withNewMetadata()
                .withName("quota")
                .withNamespace("ns-fix")
                .endMetadata()
                .withNewStatus()
                .withHard(Map.of("cpu", new Quantity("2"), "memory", new Quantity("4Gi")))
                .withUsed(Map.of("cpu", new Quantity("500m")))
                .endStatus()
                .build())
        .create();

    adminClient
        .limitRanges()
        .inNamespace("ns-fix")
        .resource(
            new LimitRangeBuilder()
                .withNewMetadata()
                .withName("limits")
                .withNamespace("ns-fix")
                .endMetadata()
                .withNewSpec()
                .addNewLimit()
                .withType("Container")
                .withMax(Map.of("memory", new Quantity("1Gi")))
                .withDefault(Map.of("cpu", new Quantity("200m")))
                .withDefaultRequest(Map.of("cpu", new Quantity("100m")))
                .endLimit()
                .endSpec()
                .build())
        .create();

    for (Map.Entry<String, String> pvc :
        Map.of("pvc-bound", "Bound", "pvc-pending", "Pending").entrySet()) {
      adminClient
          .persistentVolumeClaims()
          .inNamespace("ns-fix")
          .resource(
              new PersistentVolumeClaimBuilder()
                  .withNewMetadata()
                  .withName(pvc.getKey())
                  .withNamespace("ns-fix")
                  .endMetadata()
                  .withNewStatus()
                  .withPhase(pvc.getValue())
                  .endStatus()
                  .build())
          .create();
    }

    // A crashlooping pod whose last restart finished just now: counts as a
    // failing pod and contributes its restart total to recentRestarts.
    adminClient
        .pods()
        .inNamespace("ns-fix")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("bad-pod")
                .withNamespace("ns-fix")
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
                .withRestartCount(5)
                .withNewState()
                .withNewWaiting()
                .withReason("CrashLoopBackOff")
                .endWaiting()
                .endState()
                .withNewLastState()
                .withNewTerminated()
                .withReason("Error")
                .withExitCode(1)
                .withFinishedAt(Instant.now().toString())
                .endTerminated()
                .endLastState()
                .endContainerStatus()
                .endStatus()
                .build())
        .create();

    adminClient
        .v1()
        .events()
        .inNamespace("ns-fix")
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName("warn-evt")
                .withNamespace("ns-fix")
                .endMetadata()
                .withType("Warning")
                .withReason("FailedScheduling")
                .build())
        .create();

    for (String svc : List.of("svc-a", "svc-b")) {
      adminClient
          .services()
          .inNamespace("ns-fix")
          .resource(
              new ServiceBuilder()
                  .withNewMetadata()
                  .withName(svc)
                  .withNamespace("ns-fix")
                  .endMetadata()
                  .build())
          .create();
    }
    adminClient
        .network()
        .v1()
        .ingresses()
        .inNamespace("ns-fix")
        .resource(
            new IngressBuilder()
                .withNewMetadata()
                .withName("ing")
                .withNamespace("ns-fix")
                .endMetadata()
                .build())
        .create();
    adminClient
        .configMaps()
        .inNamespace("ns-fix")
        .resource(
            new ConfigMapBuilder()
                .withNewMetadata()
                .withName("cm")
                .withNamespace("ns-fix")
                .endMetadata()
                .build())
        .create();
    adminClient
        .secrets()
        .inNamespace("ns-fix")
        .resource(
            new SecretBuilder()
                .withNewMetadata()
                .withName("sec")
                .withNamespace("ns-fix")
                .endMetadata()
                .build())
        .create();

    JsonNode e =
        entryAwaiting(
            "ns-fix", "ns-fix",
            entry -> entry.get("counts").get("secrets").asLong() == 1);

    assertThat(e.get("context").asString()).isEqualTo("ctx");
    assertThat(e.get("name").asString()).isEqualTo("ns-fix");
    assertThat(e.get("status").asString()).isEqualTo("Active");
    assertThat(e.get("createdAt").asString()).isNotBlank();
    assertThat(e.get("labels").get("team").asString()).isEqualTo("a");
    assertThat(e.get("annotations").get("owner").asString()).isEqualTo("platform");

    // quota used-vs-limit — one row per (quota, resource)
    JsonNode cpu =
        StreamSupport.stream(e.get("quotas").spliterator(), false)
            .filter(q -> "cpu".equals(q.get("resource").asString()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no cpu quota row in " + e));
    assertThat(cpu.get("quota").asString()).isEqualTo("quota");
    assertThat(cpu.get("used").asString()).isEqualTo("500m");
    assertThat(cpu.get("hard").asString()).isEqualTo("2");

    // limit-range summary
    JsonNode lr = e.get("limitRanges").get(0);
    assertThat(lr.get("limitRange").asString()).isEqualTo("limits");
    assertThat(lr.get("type").asString()).isEqualTo("Container");
    assertThat(lr.get("max").get("memory").asString()).isEqualTo("1Gi");
    assertThat(lr.get("defaultLimit").get("cpu").asString()).isEqualTo("200m");
    assertThat(lr.get("defaultRequest").get("cpu").asString()).isEqualTo("100m");

    // PVC status counts
    assertThat(e.get("pvcCounts").get("bound").asLong()).isEqualTo(1);
    assertThat(e.get("pvcCounts").get("pending").asLong()).isEqualTo(1);
    assertThat(e.get("pvcCounts").get("total").asLong()).isEqualTo(2);

    // health indicators
    assertThat(e.get("health").get("failingPods").asLong()).isEqualTo(1);
    assertThat(e.get("health").get("warningEvents").asLong()).isEqualTo(1);
    assertThat(e.get("health").get("recentRestarts").asLong()).isEqualTo(5);

    // network/config counts
    assertThat(e.get("counts").get("services").asLong()).isEqualTo(2);
    assertThat(e.get("counts").get("ingresses").asLong()).isEqualTo(1);
    assertThat(e.get("counts").get("configMaps").asLong()).isEqualTo(1);
    assertThat(e.get("counts").get("secrets").asLong()).isEqualTo(1);
  }

  @Test
  void multi_namespace_selection_returns_one_entry_per_namespace() {
    createNamespace("ns-one", Map.of());
    createNamespace("ns-two", Map.of());

    JsonNode[] body = new JsonNode[1];
    await(
        "overview entries for ns-one + ns-two",
        Duration.ofSeconds(15),
        () -> {
          body[0] = overview("ns-one,ns-two");
          return entry(body[0], "ns-one") != null && entry(body[0], "ns-two") != null;
        });

    assertThat(body[0]).hasSize(2);
    assertThat(entry(body[0], "ns-one").get("context").asString()).isEqualTo("ctx");
    assertThat(entry(body[0], "ns-two").get("status").asString()).isEqualTo("Active");
  }

  @Test
  void unknown_namespace_yields_not_found_entry() {
    JsonNode e = entryAwaiting("ghost-ns", "ghost-ns", entry -> true);
    assertThat(e.get("name").asString()).isEqualTo("ghost-ns");
    assertThat(e.get("context").asString()).isEqualTo("ctx");
    assertThat(e.get("status").asString()).isEqualTo("NotFound");
    assertThat(e.get("counts").get("services").asLong()).isZero();
  }

  @Test
  void unknown_context_returns_404() {
    ResponseEntity<String> response =
        rest.getForEntity(
            url("/api/clusters/nope/namespaces/overview?namespaces=x"), String.class);
    assertThat(response.getStatusCode().value()).isEqualTo(404);
  }
}
