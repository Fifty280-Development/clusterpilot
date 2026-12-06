package io.github.fifty280.cluster.pilot.resource;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.EndpointsBuilder;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.NamespaceBuilder;
import io.fabric8.kubernetes.api.model.NodeBuilder;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.PersistentVolumeBuilder;
import io.fabric8.kubernetes.api.model.PersistentVolumeClaimBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.api.model.ServiceAccountBuilder;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.DaemonSetBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.ReplicaSetBuilder;
import io.fabric8.kubernetes.api.model.apps.StatefulSetBuilder;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscalerBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.CronJobBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.IngressBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyBuilder;
import io.fabric8.kubernetes.api.model.rbac.ClusterRoleBindingBuilder;
import io.fabric8.kubernetes.api.model.rbac.ClusterRoleBuilder;
import io.fabric8.kubernetes.api.model.rbac.RoleBindingBuilder;
import io.fabric8.kubernetes.api.model.rbac.RoleBuilder;
import io.fabric8.kubernetes.api.model.storage.StorageClassBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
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
 * REQ-004.1 — the kind-agnostic table model served from the informer cache:
 * column definitions + typed row values per registered kind, with cell values
 * matching the fixture objects' fields. Rows are read from
 * {@code ClusterSession}'s informer store — never a re-list per request.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ResourceServiceIT {

  private static KubernetesMockServer cluster;

  /** Every request the mock API server received, drained in the background. */
  private static final ConcurrentLinkedQueue<RecordedRequest> REQUESTS =
      new ConcurrentLinkedQueue<>();
  private static Thread requestDrainer;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    requestDrainer = new Thread(ResourceServiceIT::drainRequests, "request-drainer");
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
  @Autowired KindRegistry registry;
  @Autowired io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager connections;

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    rest.postForEntity(url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    assertThat(connections.session("ctx")).isPresent();
    assertThat(connections.session("ctx").get().protection()).isEqualTo(ProtectionState.OPEN);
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

  private JsonNode table(String context, String kind, String namespace) {
    String path = "/api/clusters/" + context + "/kinds/" + kind + "/table";
    if (namespace != null) {
      path += "?namespace=" + namespace;
    }
    ResponseEntity<JsonNode> response = rest.getForEntity(url(path), JsonNode.class);
    assertThat(response.getStatusCode().is2xxSuccessful())
        .as("GET %s -> 2xx (body: %s)", path, response.getBody())
        .isTrue();
    return response.getBody();
  }

  private JsonNode tableAwaitingRow(String context, String kind, String namespace, String name) {
    JsonNode[] model = new JsonNode[1];
    await(
        "row " + name + " for kind " + kind,
        Duration.ofSeconds(15),
        () -> {
          model[0] = table(context, kind, namespace);
          return StreamSupport.stream(model[0].get("rows").spliterator(), false)
              .anyMatch(r -> name.equals(r.get("name").asString()));
        });
    return model[0];
  }

  private static List<String> columnKeys(JsonNode model) {
    return StreamSupport.stream(model.get("columns").spliterator(), false)
        .map(c -> c.get("key").asString())
        .toList();
  }

  private static JsonNode cell(JsonNode row, String key) {
    JsonNode cell = row.get("cells").get(key);
    assertThat(cell).as("row has a %s cell", key).isNotNull();
    return cell;
  }

  private static void assertCell(JsonNode row, String key, String type, Object value) {
    JsonNode cell = cell(row, key);
    assertThat(cell.get("type").asString()).as("%s cell type", key).isEqualTo(type);
    JsonNode v = cell.get("value");
    switch (value) {
      case null -> assertThat(v.isNull() || v.asString().isEmpty())
          .as("%s cell empty", key)
          .isTrue();
      case Double d -> assertThat(v.asDouble()).as("%s cell value", key).isEqualTo(d);
      case Long l -> assertThat(v.asLong()).as("%s cell value", key).isEqualTo(l);
      case Integer i -> assertThat(v.asLong()).as("%s cell value", key).isEqualTo(i.longValue());
      default -> assertThat(v.asString()).as("%s cell value", key).isEqualTo(value.toString());
    }
  }

  private static JsonNode rowNamed(JsonNode model, String name) {
    return StreamSupport.stream(model.get("rows").spliterator(), false)
        .filter(r -> name.equals(r.get("name").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no row named " + name + " in " + model));
  }

  private static long podListCalls() {
    return REQUESTS.stream()
        .filter(
            r ->
                "GET".equalsIgnoreCase(r.getMethod())
                    && r.getPath() != null
                    && r.getPath().startsWith("/api/v1/pods")
                    && !r.getPath().contains("watch=true"))
        .count();
  }

  // ------------------------------------------------------------------ tests

  @Test
  void pod_table_matches_fixture() {
    var created =
        adminClient
            .pods()
            .inNamespace("team-a")
            .resource(
                new PodBuilder()
                    .withNewMetadata()
                    .withName("web")
                    .withNamespace("team-a")
                    .endMetadata()
                    .withNewSpec()
                    .withNodeName("node-1")
                    .addNewContainer()
                    .withName("app")
                    .withImage("nginx")
                    .endContainer()
                    .addNewContainer()
                    .withName("sidecar")
                    .withImage("envoy")
                    .endContainer()
                    .endSpec()
                    .withNewStatus()
                    .withPhase("Running")
                    .withPodIP("10.0.0.5")
                    .addNewContainerStatus()
                    .withName("app")
                    .withReady(true)
                    .withRestartCount(2)
                    .endContainerStatus()
                    .addNewContainerStatus()
                    .withName("sidecar")
                    .withReady(false)
                    .withRestartCount(0)
                    .endContainerStatus()
                    .endStatus()
                    .build())
            .create();

    JsonNode model = tableAwaitingRow("ctx", "pods", null, "web");

    assertThat(model.get("context").asString()).isEqualTo("ctx");
    assertThat(model.get("kind").asString()).isEqualTo("pods");
    assertThat(columnKeys(model))
        .containsExactly(
            "kind", "name", "namespace", "ready", "status", "restarts", "node", "ip", "age");

    // Kind/Name are mandatory columns (REQ-004.6 — cannot be hidden).
    for (JsonNode column : model.get("columns")) {
      if (List.of("kind", "name").contains(column.get("key").asString())) {
        assertThat(column.get("mandatory").asBoolean())
            .as("%s column is mandatory", column.get("key").asString())
            .isTrue();
      }
    }

    JsonNode row = rowNamed(model, "web");
    assertThat(row.get("context").asString()).isEqualTo("ctx");
    assertThat(row.get("namespace").asString()).isEqualTo("team-a");
    assertThat(row.get("name").asString()).isEqualTo("web");
    assertThat(row.get("uid").asString()).isNotBlank();

    assertCell(row, "kind", "text", "Pod");
    assertCell(row, "name", "text", "web");
    assertCell(row, "namespace", "text", "team-a");
    assertCell(row, "ready", "number", 0.5);
    assertThat(cell(row, "ready").get("display").asString()).isEqualTo("1/2");
    assertCell(row, "status", "status", "Running");
    assertCell(row, "restarts", "number", 2);
    assertCell(row, "node", "text", "node-1");
    assertCell(row, "ip", "text", "10.0.0.5");

    JsonNode age = cell(row, "age");
    assertThat(age.get("type").asString()).isEqualTo("age");
    assertThat(age.get("value").asLong())
        .as("age cell sorts on the creation timestamp (epoch millis)")
        .isEqualTo(
            Instant.parse(created.getMetadata().getCreationTimestamp()).toEpochMilli());

    // O(cache): repeated table calls are served by the informer — one LIST only.
    long listsBefore = podListCalls();
    table("ctx", "pods", null);
    table("ctx", "pods", null);
    assertThat(podListCalls())
        .as("no re-list issued per table request")
        .isEqualTo(listsBefore);
  }

  /**
   * Phase-6 Task 2 — every row also carries the object's {@code labels}
   * (selector-mode matching) and {@code ownerUids} (ownerReference uids, so
   * {@code resource-delta} frames can be client-matched to an embedded view).
   */
  @Test
  void pod_row_carries_labels_and_owner_uids() {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("owned")
                .withNamespace("team-a")
                .addToLabels("app", "web")
                .addToLabels("tier", "frontend")
                .addNewOwnerReference()
                .withApiVersion("apps/v1")
                .withKind("ReplicaSet")
                .withName("web-6cc58f4b9d")
                .withUid("rs-uid-0001")
                .endOwnerReference()
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .build())
        .create();

    JsonNode model = tableAwaitingRow("ctx", "pods", null, "owned");
    JsonNode row = rowNamed(model, "owned");

    JsonNode labels = row.get("labels");
    assertThat(labels).as("row carries the object's labels").isNotNull();
    assertThat(labels.get("app").asString()).isEqualTo("web");
    assertThat(labels.get("tier").asString()).isEqualTo("frontend");

    JsonNode ownerUids = row.get("ownerUids");
    assertThat(ownerUids).as("row carries ownerReference uids").isNotNull();
    assertThat(ownerUids.isArray()).isTrue();
    assertThat(
            StreamSupport.stream(ownerUids.spliterator(), false)
                .map(JsonNode::asString)
                .toList())
        .containsExactly("rs-uid-0001");
  }

  @Test
  void namespace_filter_limits_rows() {
    for (String ns : List.of("team-a", "team-b")) {
      adminClient
          .pods()
          .inNamespace(ns)
          .resource(
              new PodBuilder()
                  .withNewMetadata()
                  .withName("web-" + ns)
                  .withNamespace(ns)
                  .endMetadata()
                  .withNewSpec()
                  .addNewContainer()
                  .withName("app")
                  .withImage("nginx")
                  .endContainer()
                  .endSpec()
                  .build())
          .create();
    }

    JsonNode model = tableAwaitingRow("ctx", "pods", "team-a", "web-team-a");
    assertThat(model.get("rows"))
        .allSatisfy(r -> assertThat(r.get("namespace").asString()).isEqualTo("team-a"));
    assertThat(
            StreamSupport.stream(model.get("rows").spliterator(), false)
                .anyMatch(r -> "web-team-b".equals(r.get("name").asString())))
        .as("other namespaces filtered out")
        .isFalse();
  }

  @Test
  void kind_names_resolve_case_and_singular_aliases() {
    adminClient
        .pods()
        .inNamespace("default")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("solo")
                .withNamespace("default")
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .build())
        .create();

    JsonNode byPlural = tableAwaitingRow("ctx", "pods", "default", "solo");
    // The namespace tree links to /kinds/Namespace/table — kind-style names work.
    assertThat(tableAwaitingRow("ctx", "Pod", "default", "solo").get("kind").asString())
        .isEqualTo(byPlural.get("kind").asString());
    assertThat(tableAwaitingRow("ctx", "pod", "default", "solo").get("kind").asString())
        .isEqualTo("pods");
  }

  /**
   * REQ-004.1 phase gate: for EVERY registered kind the API returns column
   * definitions and rows whose typed cell values match the fixture's fields.
   * Fixtures live in the {@code fx} namespace (cluster-scoped kinds ignore it).
   */
  @Test
  void every_registered_kind_returns_columns_and_matching_rows() {
    assertThat(registry.kinds().stream().map(KindRegistry.KindDef::kind).toList())
        .as("SRS Appendix 4.1 core kinds registered")
        .containsExactlyInAnyOrder(
            "pods", "deployments", "replicasets", "statefulsets", "daemonsets",
            "jobs", "cronjobs",
            "services", "endpoints", "ingresses", "networkpolicies",
            "configmaps", "secrets",
            "namespaces", "nodes",
            "persistentvolumeclaims", "persistentvolumes", "storageclasses",
            "events", "serviceaccounts", "horizontalpodautoscalers",
            "roles", "rolebindings", "clusterroles", "clusterrolebindings",
            "certificatesigningrequests");

    for (KindRegistry.KindDef def : registry.kinds()) {
      KindFixture fixture = fixtures().get(def.kind());
      assertThat(fixture).as("fixture for kind %s", def.kind()).isNotNull();

      HasMetadata object = fixture.object();
      String name = object.getMetadata().getName();
      if (object.getMetadata().getNamespace() != null) {
        adminClient.resource(object).inNamespace(object.getMetadata().getNamespace()).create();
      } else {
        adminClient.resource(object).create();
      }

      JsonNode model = tableAwaitingRow("ctx", def.kind(), null, name);
      assertThat(model.get("kind").asString()).isEqualTo(def.kind());
      assertThat(columnKeys(model))
          .as("kind %s carries the mandatory columns and an age column", def.kind())
          .contains("kind", "name", "age")
          .hasSizeGreaterThanOrEqualTo(4);

      JsonNode row = rowNamed(model, name);
      assertThat(row.get("context").asString()).isEqualTo("ctx");
      assertThat(row.get("uid").asString()).isNotBlank();
      assertCell(row, "kind", "text", def.kindName());
      assertCell(row, "name", "text", name);
      fixture
          .cells()
          .forEach(
              (key, expected) ->
                  assertCell(row, key, cell(row, key).get("type").asString(), expected));
      fixture
          .displays()
          .forEach(
              (key, expected) ->
                  assertThat(cell(row, key).get("display").asString())
                      .as("%s cell %s display", def.kind(), key)
                      .isEqualTo(expected));
    }
  }

  /** One fixture object + the cells whose value/display must match its fields. */
  private record KindFixture(
      HasMetadata object, Map<String, Object> cells, Map<String, String> displays) {
    KindFixture(HasMetadata object, Map<String, Object> cells) {
      this(object, cells, Map.of());
    }
  }

  private static ObjectMetaBuilder meta(
      ObjectMetaBuilder builder, String name, boolean namespaced) {
    return builder.withName(name).withNamespace(namespaced ? "fx" : null);
  }

  private static Map<String, KindFixture> fixtures() {
    Map<String, KindFixture> fx = new LinkedHashMap<>();

    fx.put(
        "pods",
        new KindFixture(
            new PodBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-pod", true).build())
                .withNewSpec()
                .withNodeName("node-1")
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .withPodIP("10.0.0.7")
                .endStatus()
                .build(),
            Map.of("status", "Running", "restarts", 0, "node", "node-1", "ip", "10.0.0.7"),
            Map.of("ready", "0/1")));

    fx.put(
        "deployments",
        new KindFixture(
            new DeploymentBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-deploy", true).build())
                .withNewSpec()
                .withReplicas(3)
                .endSpec()
                .withNewStatus()
                .withReplicas(3)
                .withReadyReplicas(2)
                .withUpdatedReplicas(3)
                .withAvailableReplicas(2)
                .endStatus()
                .build(),
            Map.of("upToDate", 3, "available", 2),
            Map.of("ready", "2/3")));

    fx.put(
        "replicasets",
        new KindFixture(
            new ReplicaSetBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-rs", true).build())
                .withNewSpec()
                .withReplicas(3)
                .endSpec()
                .withNewStatus()
                .withReplicas(3)
                .withReadyReplicas(2)
                .endStatus()
                .build(),
            Map.of("desired", 3, "current", 3, "ready", 2)));

    fx.put(
        "statefulsets",
        new KindFixture(
            new StatefulSetBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-sts", true).build())
                .withNewSpec()
                .withReplicas(3)
                .withServiceName("fx-svc")
                .endSpec()
                .withNewStatus()
                .withReplicas(3)
                .withReadyReplicas(2)
                .endStatus()
                .build(),
            Map.of(),
            Map.of("ready", "2/3")));

    fx.put(
        "daemonsets",
        new KindFixture(
            new DaemonSetBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-ds", true).build())
                .withNewStatus()
                .withDesiredNumberScheduled(5)
                .withCurrentNumberScheduled(5)
                .withNumberReady(4)
                .withUpdatedNumberScheduled(5)
                .withNumberAvailable(4)
                .endStatus()
                .build(),
            Map.of(
                "desired", 5,
                "current", 5,
                "ready", 4,
                "upToDate", 5,
                "available", 4)));

    fx.put(
        "jobs",
        new KindFixture(
            new JobBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-job", true).build())
                .withNewSpec()
                .withCompletions(2)
                .endSpec()
                .withNewStatus()
                .withSucceeded(1)
                .addNewCondition()
                .withType("Complete")
                .withStatus("True")
                .endCondition()
                .endStatus()
                .build(),
            Map.of("status", "Complete"),
            Map.of("completions", "1/2")));

    fx.put(
        "cronjobs",
        new KindFixture(
            new CronJobBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-cron", true).build())
                .withNewSpec()
                .withSchedule("*/5 * * * *")
                .withSuspend(false)
                .endSpec()
                .withNewStatus()
                .addNewActive()
                .withName("fx-job")
                .endActive()
                .withLastScheduleTime("2026-11-13T09:00:00Z")
                .endStatus()
                .build(),
            Map.of("schedule", "*/5 * * * *", "suspend", "false", "active", 1)));

    fx.put(
        "services",
        new KindFixture(
            new ServiceBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-svc", true).build())
                .withNewSpec()
                .withType("ClusterIP")
                .withClusterIP("10.96.1.2")
                .addNewPort()
                .withPort(80)
                .withProtocol("TCP")
                .endPort()
                .endSpec()
                .build(),
            Map.of("type", "ClusterIP", "clusterIp", "10.96.1.2", "ports", "80/TCP")));

    fx.put(
        "endpoints",
        new KindFixture(
            new EndpointsBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-ep", true).build())
                .addNewSubset()
                .addNewAddress()
                .withIp("10.0.0.5")
                .endAddress()
                .addNewPort()
                .withPort(80)
                .endPort()
                .endSubset()
                .build(),
            Map.of("endpoints", "10.0.0.5:80")));

    fx.put(
        "ingresses",
        new KindFixture(
            new IngressBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-ing", true).build())
                .withNewSpec()
                .withIngressClassName("nginx")
                .addNewRule()
                .withHost("app.example.com")
                .endRule()
                .endSpec()
                .withNewStatus()
                .withNewLoadBalancer()
                .addNewIngress()
                .withIp("1.2.3.4")
                .endIngress()
                .endLoadBalancer()
                .endStatus()
                .build(),
            Map.of(
                "class", "nginx",
                "hosts", "app.example.com",
                "address", "1.2.3.4")));

    fx.put(
        "networkpolicies",
        new KindFixture(
            new NetworkPolicyBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-np", true).build())
                .withNewSpec()
                .withNewPodSelector()
                .addToMatchLabels("app", "web")
                .endPodSelector()
                .endSpec()
                .build(),
            Map.of("podSelector", "app=web")));

    fx.put(
        "configmaps",
        new KindFixture(
            new ConfigMapBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-cm", true).build())
                .addToData("a", "1")
                .addToData("b", "2")
                .build(),
            Map.of("data", 2)));

    fx.put(
        "secrets",
        new KindFixture(
            new SecretBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-secret", true).build())
                .withType("Opaque")
                .addToData("k", "djE=")
                .addToData("k2", "djI=")
                .build(),
            Map.of("type", "Opaque", "data", 2)));

    fx.put(
        "namespaces",
        new KindFixture(
            new NamespaceBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-ns", false).build())
                .withNewStatus()
                .withPhase("Active")
                .endStatus()
                .build(),
            Map.of("status", "Active")));

    fx.put(
        "nodes",
        new KindFixture(
            new NodeBuilder()
                .withMetadata(
                    meta(new ObjectMetaBuilder(), "fx-node", false)
                        .addToLabels("node-role.kubernetes.io/control-plane", "")
                        .build())
                .withNewStatus()
                .addNewCondition()
                .withType("Ready")
                .withStatus("True")
                .endCondition()
                .withNewNodeInfo()
                .withKubeletVersion("v1.29.0")
                .endNodeInfo()
                .addNewAddress()
                .withType("InternalIP")
                .withAddress("192.168.1.10")
                .endAddress()
                .endStatus()
                .build(),
            Map.of(
                "status", "Ready",
                "roles", "control-plane",
                "version", "v1.29.0",
                "internalIp", "192.168.1.10")));

    fx.put(
        "persistentvolumeclaims",
        new KindFixture(
            new PersistentVolumeClaimBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-pvc", true).build())
                .withNewSpec()
                .withAccessModes("ReadWriteOnce")
                .withStorageClassName("fast")
                .withVolumeName("fx-pv")
                .endSpec()
                .withNewStatus()
                .withPhase("Bound")
                .endStatus()
                .build(),
            Map.of(
                "status", "Bound",
                "volume", "fx-pv",
                "accessModes", "RWO",
                "storageClass", "fast")));

    fx.put(
        "persistentvolumes",
        new KindFixture(
            new PersistentVolumeBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-pv", false).build())
                .withNewSpec()
                .withAccessModes("ReadWriteOnce")
                .withPersistentVolumeReclaimPolicy("Retain")
                .withStorageClassName("fast")
                .withNewClaimRef()
                .withNamespace("fx")
                .withName("fx-pvc")
                .endClaimRef()
                .endSpec()
                .withNewStatus()
                .withPhase("Bound")
                .endStatus()
                .build(),
            Map.of(
                "reclaimPolicy", "Retain",
                "status", "Bound",
                "claim", "fx/fx-pvc",
                "storageClass", "fast")));

    fx.put(
        "storageclasses",
        new KindFixture(
            new StorageClassBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-sc", false).build())
                .withProvisioner("ebs.csi.aws.com")
                .withReclaimPolicy("Delete")
                .withVolumeBindingMode("WaitForFirstConsumer")
                .withAllowVolumeExpansion(true)
                .build(),
            Map.of(
                "provisioner", "ebs.csi.aws.com",
                "reclaimPolicy", "Delete",
                "volumeBindingMode", "WaitForFirstConsumer",
                "allowVolumeExpansion", "true")));

    fx.put(
        "events",
        new KindFixture(
            new EventBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-event", true).build())
                .withType("Warning")
                .withReason("FailedScheduling")
                .withMessage("no nodes available")
                .withLastTimestamp("2026-11-13T09:30:00Z")
                .withNewInvolvedObject()
                .withKind("Pod")
                .withName("fx-pod")
                .withNamespace("fx")
                .endInvolvedObject()
                .build(),
            Map.of(
                "type", "Warning",
                "reason", "FailedScheduling",
                "object", "Pod/fx-pod",
                "message", "no nodes available")));

    fx.put(
        "serviceaccounts",
        new KindFixture(
            new ServiceAccountBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-sa", true).build())
                .addNewSecret()
                .withName("fx-token")
                .endSecret()
                .build(),
            Map.of("secrets", 1)));

    fx.put(
        "horizontalpodautoscalers",
        new KindFixture(
            new HorizontalPodAutoscalerBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-hpa", true).build())
                .withNewSpec()
                .withNewScaleTargetRef()
                .withApiVersion("apps/v1")
                .withKind("Deployment")
                .withName("fx-deploy")
                .endScaleTargetRef()
                .withMinReplicas(1)
                .withMaxReplicas(5)
                .endSpec()
                .withNewStatus()
                .withCurrentReplicas(2)
                .endStatus()
                .build(),
            Map.of(
                "reference", "Deployment/fx-deploy",
                "minPods", 1,
                "maxPods", 5,
                "replicas", 2)));

    fx.put(
        "roles",
        new KindFixture(
            new RoleBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-role", true).build())
                .addNewRule()
                .withApiGroups("")
                .withResources("pods")
                .withVerbs("get", "list", "watch")
                .endRule()
                .addNewRule()
                .withApiGroups("apps")
                .withResources("deployments")
                .withVerbs("get")
                .endRule()
                .build(),
            Map.of("rules", 2)));

    fx.put(
        "rolebindings",
        new KindFixture(
            new RoleBindingBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-rb", true).build())
                .withNewRoleRef()
                .withApiGroup("rbac.authorization.k8s.io")
                .withKind("Role")
                .withName("fx-role")
                .endRoleRef()
                .addNewSubject()
                .withKind("ServiceAccount")
                .withName("fx-sa")
                .withNamespace("fx")
                .endSubject()
                .addNewSubject()
                .withKind("User")
                .withName("alice")
                .endSubject()
                .build(),
            Map.of("roleRef", "Role/fx-role", "subjects", 2)));

    fx.put(
        "clusterroles",
        new KindFixture(
            new ClusterRoleBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-crole", false).build())
                .addNewRule()
                .withApiGroups("")
                .withResources("nodes")
                .withVerbs("get", "list", "watch")
                .endRule()
                .build(),
            Map.of("rules", 1)));

    fx.put(
        "clusterrolebindings",
        new KindFixture(
            new ClusterRoleBindingBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-crb", false).build())
                .withNewRoleRef()
                .withApiGroup("rbac.authorization.k8s.io")
                .withKind("ClusterRole")
                .withName("fx-crole")
                .endRoleRef()
                .addNewSubject()
                .withKind("Group")
                .withName("system:masters")
                .endSubject()
                .build(),
            Map.of("roleRef", "ClusterRole/fx-crole", "subjects", 1)));

    fx.put(
        "certificatesigningrequests",
        new KindFixture(
            new CertificateSigningRequestBuilder()
                .withMetadata(meta(new ObjectMetaBuilder(), "fx-csr", false).build())
                .withNewSpec()
                .withRequest("Y2VydC1yZXF1ZXN0")
                .withSignerName("kubernetes.io/kubelet-serving")
                .withUsername("system:node:fx-node")
                .withExpirationSeconds(3600)
                .endSpec()
                .withNewStatus()
                .addNewCondition()
                .withType("Approved")
                .withStatus("True")
                .endCondition()
                .endStatus()
                .build(),
            Map.of(
                "signer", "kubernetes.io/kubelet-serving",
                "requestor", "system:node:fx-node",
                "requestedDuration", "1h",
                "condition", "Approved")));

    return fx;
  }

  @Test
  void unknown_kind_and_unknown_context_return_404() {
    ResponseEntity<String> badKind =
        rest.getForEntity(url("/api/clusters/ctx/kinds/frobs/table"), String.class);
    assertThat(badKind.getStatusCode().value()).isEqualTo(404);
    assertThat(badKind.getBody()).contains("frobs");

    ResponseEntity<String> badContext =
        rest.getForEntity(url("/api/clusters/nope/kinds/pods/table"), String.class);
    assertThat(badContext.getStatusCode().value()).isEqualTo(404);
  }
}
