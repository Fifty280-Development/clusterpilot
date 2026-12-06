package io.github.fifty280.cluster.pilot.detail;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.NodeBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.Quantity;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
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
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-007.1 — the resource detail DTO:
 * {@code GET /api/clusters/{context}/kinds/{kind}/{namespace}/{name}/detail}
 * returns the overview summary fields, the object's YAML, involved-object
 * events only, and the kind's declared tab list — all served from the
 * informer cache.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class ResourceDetailIT {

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
    rest.postForEntity(url("/api/clusters/ctx/connect"), null, String.class);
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

  private ResponseEntity<JsonNode> detailResponse(
      String context, String kind, String namespace, String name) {
    return rest.getForEntity(
        url(
            "/api/clusters/" + context + "/kinds/" + kind + "/" + namespace + "/" + name
                + "/detail"),
        JsonNode.class);
  }

  /** Polls the endpoint until it answers 2xx (informer sync is async). */
  private JsonNode detailAwaited(String context, String kind, String namespace, String name) {
    JsonNode[] body = new JsonNode[1];
    await(
        "detail for " + kind + "/" + namespace + "/" + name,
        Duration.ofSeconds(15),
        () -> {
          ResponseEntity<JsonNode> response = detailResponse(context, kind, namespace, name);
          if (!response.getStatusCode().is2xxSuccessful()) {
            return false;
          }
          body[0] = response.getBody();
          return true;
        });
    return body[0];
  }

  private static JsonNode overviewField(JsonNode detail, String key) {
    return StreamSupport.stream(detail.get("overview").spliterator(), false)
        .filter(f -> key.equals(f.get("key").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no overview field " + key + " in " + detail));
  }

  private static List<String> eventNames(JsonNode detail) {
    return StreamSupport.stream(detail.get("events").spliterator(), false)
        .map(e -> e.get("name").asString())
        .toList();
  }

  private static JsonNode conditionOf(JsonNode detail, String type) {
    return StreamSupport.stream(detail.get("conditions").spliterator(), false)
        .filter(c -> type.equals(c.get("type").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no condition " + type + " in " + detail));
  }

  // ------------------------------------------------------------------ fixtures

  private void createPodWeb(String podName) {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName(podName)
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .withNodeName("node-1")
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .withPodIP("10.0.0.5")
                .endStatus()
                .build())
        .create();
  }

  private void createEvent(String name, String objKind, String ns, String objName, String type,
      String reason, String message) {
    adminClient
        .v1()
        .events()
        .inNamespace(ns)
        .resource(
            new EventBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .endMetadata()
                .withNewInvolvedObject()
                .withKind(objKind)
                .withNamespace(ns)
                .withName(objName)
                .endInvolvedObject()
                .withType(type)
                .withReason(reason)
                .withMessage(message)
                .withCount(3)
                .withFirstTimestamp("2026-11-13T10:00:00Z")
                .withLastTimestamp("2026-11-13T10:05:00Z")
                .build())
        .create();
  }

  // ------------------------------------------------------------------ tests

  private static JsonNode parseYaml(String yaml) {
    try {
      return new YAMLMapper().readTree(yaml);
    } catch (Exception e) {
      throw new AssertionError("detail yaml did not parse: " + yaml, e);
    }
  }

  @Test
  void pod_detail_contains_all_sections() {
    createPodWeb("web-detail");
    createEvent(
        "evt-web-detail", "Pod", "team-a", "web-detail",
        "Warning", "BackOff", "back-off restarting");

    JsonNode detail = detailAwaited("ctx", "pods", "team-a", "web-detail");

    assertThat(detail.get("context").asString()).isEqualTo("ctx");
    assertThat(detail.get("kind").asString()).isEqualTo("pods");
    assertThat(detail.get("kindName").asString()).isEqualTo("Pod");
    assertThat(detail.get("namespace").asString()).isEqualTo("team-a");
    assertThat(detail.get("name").asString()).isEqualTo("web-detail");
    assertThat(detail.get("uid").asString()).isNotBlank();

    // overview: labeled fields carrying the registry's typed cell values
    JsonNode status = overviewField(detail, "status").get("value");
    assertThat(status.get("type").asString()).isEqualTo("status");
    assertThat(status.get("value").asString()).isEqualTo("Running");
    assertThat(overviewField(detail, "node").get("value").get("display").asString())
        .isEqualTo("node-1");
    assertThat(overviewField(detail, "name").get("label").asString()).isEqualTo("Name");

    // yaml: parses as YAML and round-trips the object's identity
    JsonNode parsed = parseYaml(detail.get("yaml").asString());
    assertThat(parsed.get("kind").asString()).isEqualTo("Pod");
    assertThat(parsed.get("metadata").get("name").asString()).isEqualTo("web-detail");
    assertThat(parsed.get("metadata").get("namespace").asString()).isEqualTo("team-a");

    // events: the involved-object event is present
    JsonNode event =
        StreamSupport.stream(detail.get("events").spliterator(), false)
            .filter(e -> "evt-web-detail".equals(e.get("name").asString()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("involved event missing: " + detail));
    assertThat(event.get("type").asString()).isEqualTo("Warning");
    assertThat(event.get("reason").asString()).isEqualTo("BackOff");
    assertThat(event.get("message").asString()).isEqualTo("back-off restarting");
    assertThat(event.get("count").asInt()).isEqualTo(3);
    assertThat(event.get("lastSeen").asString()).isEqualTo("2026-11-13T10:05:00Z");
    assertThat(event.get("uid").asString()).isNotBlank();

    // tabs: the kind's declared tab list — pods get a logs tab
    assertThat(detail.get("tabs"))
        .anySatisfy(t -> assertThat(t.asString()).isEqualTo("logs"));
  }

  @Test
  void deployment_detail_contains_all_sections() {
    adminClient
        .apps()
        .deployments()
        .inNamespace("team-b")
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName("web-deploy")
                .withNamespace("team-b")
                .endMetadata()
                .withNewSpec()
                .withReplicas(3)
                .endSpec()
                .withNewStatus()
                .withReplicas(3)
                .withReadyReplicas(2)
                .withAvailableReplicas(2)
                .endStatus()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "deployments", "team-b", "web-deploy");

    assertThat(detail.get("kindName").asString()).isEqualTo("Deployment");
    assertThat(detail.get("namespace").asString()).isEqualTo("team-b");
    assertThat(overviewField(detail, "ready").get("value").get("display").asString())
        .isEqualTo("2/3");
    JsonNode yaml = parseYaml(detail.get("yaml").asString());
    assertThat(yaml.get("kind").asString()).isEqualTo("Deployment");
    assertThat(yaml.get("metadata").get("name").asString()).isEqualTo("web-deploy");
    assertThat(detail.get("events")).isNotNull();
    assertThat(detail.get("tabs"))
        .anySatisfy(t -> assertThat(t.asString()).isEqualTo("pods"));
  }

  @Test
  void pod_detail_carries_metadata_and_conditions() {
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("web-meta")
                .withNamespace("team-a")
                .addToLabels("app", "web")
                .addToAnnotations("team", "platform")
                .withCreationTimestamp("2026-11-17T09:00:00Z")
                .addNewOwnerReference()
                .withApiVersion("apps/v1")
                .withKind("ReplicaSet")
                .withName("web-rs-abc")
                .withUid("rs-uid-1")
                .withController(true)
                .endOwnerReference()
                .endMetadata()
                .withNewSpec()
                .withNodeName("node-1")
                .addNewContainer()
                .withName("app")
                .withImage("nginx")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .addNewCondition()
                .withType("Ready")
                .withStatus("False")
                .withReason("ContainersNotReady")
                .withMessage("containers with unready status: [app]")
                .withLastTransitionTime("2026-11-17T09:01:00Z")
                .endCondition()
                .addNewCondition()
                .withType("PodScheduled")
                .withStatus("True")
                .endCondition()
                .endStatus()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "pods", "team-a", "web-meta");

    // metadata: labels, annotations, ownerReferences, creationTimestamp
    JsonNode meta = detail.get("metadata");
    assertThat(meta).as("metadata block in %s", detail).isNotNull();
    assertThat(meta.get("labels").get("app").asString()).isEqualTo("web");
    assertThat(meta.get("annotations").get("team").asString()).isEqualTo("platform");
    assertThat(meta.get("creationTimestamp").asString()).isNotBlank();
    JsonNode owner = meta.get("ownerReferences").get(0);
    assertThat(owner.get("kind").asString()).isEqualTo("ReplicaSet");
    assertThat(owner.get("name").asString()).isEqualTo("web-rs-abc");
    assertThat(owner.get("uid").asString()).isEqualTo("rs-uid-1");
    assertThat(owner.get("controller").asBoolean()).isTrue();

    // conditions: the generic /status/conditions read mirrors the pod's
    JsonNode ready = conditionOf(detail, "Ready");
    assertThat(ready.get("status").asString()).isEqualTo("False");
    assertThat(ready.get("reason").asString()).isEqualTo("ContainersNotReady");
    assertThat(ready.get("message").asString())
        .isEqualTo("containers with unready status: [app]");
    assertThat(ready.get("lastTransitionTime").asString()).isEqualTo("2026-11-17T09:01:00Z");
    assertThat(conditionOf(detail, "PodScheduled").get("status").asString()).isEqualTo("True");
  }

  @Test
  void pod_detail_sections_join_spec_containers_with_status() {
    // two spec containers, status carrying ready/restartCount for each —
    // the section joins spec (name/image/resources) with status
    // (ready/restarts) by container name
    adminClient
        .pods()
        .inNamespace("team-a")
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName("web-two")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .withNodeName("node-1")
                .addNewContainer()
                .withName("app")
                .withImage("nginx:1.27")
                .withNewResources()
                .addToRequests("cpu", new Quantity("100m"))
                .addToLimits("memory", new Quantity("128Mi"))
                .endResources()
                .endContainer()
                .addNewContainer()
                .withName("sidecar")
                .withImage("envoyproxy/envoy:v1.30")
                .endContainer()
                .endSpec()
                .withNewStatus()
                .withPhase("Running")
                .addNewContainerStatus()
                .withName("app")
                .withReady(true)
                .withRestartCount(3)
                .endContainerStatus()
                .addNewContainerStatus()
                .withName("sidecar")
                .withReady(false)
                .withRestartCount(0)
                .endContainerStatus()
                .endStatus()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "pods", "team-a", "web-two");

    JsonNode containers = detail.get("sections").get("containers");
    assertThat(containers).as("sections.containers in %s", detail).isNotNull();
    assertThat(containers).hasSize(2);

    JsonNode app = containers.get(0);
    assertThat(app.get("name").asString()).isEqualTo("app");
    assertThat(app.get("image").asString()).isEqualTo("nginx:1.27");
    assertThat(app.get("ready").asBoolean()).isTrue();
    assertThat(app.get("restarts").asInt()).isEqualTo(3);
    assertThat(app.get("requests").get("cpu").asString()).isEqualTo("100m");
    assertThat(app.get("limits").get("memory").asString()).isEqualTo("128Mi");

    // no status for a container → ready=false, restarts=0 (joined by name)
    JsonNode sidecar = containers.get(1);
    assertThat(sidecar.get("name").asString()).isEqualTo("sidecar");
    assertThat(sidecar.get("image").asString()).isEqualTo("envoyproxy/envoy:v1.30");
    assertThat(sidecar.get("ready").asBoolean()).isFalse();
    assertThat(sidecar.get("restarts").asInt()).isEqualTo(0);
  }

  @Test
  void deployment_detail_sections_carry_the_selector_string() {
    // spec.selector prints back as selector syntax — the UI hands it to the
    // embedded pods table's ?selector= param
    adminClient
        .apps()
        .deployments()
        .inNamespace("team-b")
        .resource(
            new DeploymentBuilder()
                .withNewMetadata()
                .withName("web-sel")
                .withNamespace("team-b")
                .endMetadata()
                .withNewSpec()
                .withReplicas(2)
                .withNewSelector()
                .addToMatchLabels("app", "web")
                .endSelector()
                .endSpec()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "deployments", "team-b", "web-sel");

    assertThat(detail.get("sections").get("selector").asString()).isEqualTo("app=web");
  }

  @Test
  void service_detail_sections_ports_and_declares_endpoints_tab() {
    adminClient
        .services()
        .inNamespace("team-a")
        .resource(
            new ServiceBuilder()
                .withNewMetadata()
                .withName("web-svc")
                .withNamespace("team-a")
                .endMetadata()
                .withNewSpec()
                .withType("ClusterIP")
                .withClusterIP("10.96.0.42")
                .addNewPort()
                .withName("http")
                .withPort(80)
                .withNewTargetPort(8080)
                .withProtocol("TCP")
                .endPort()
                .addNewPort()
                .withName("https")
                .withPort(443)
                .withNewTargetPort(8443)
                .endPort()
                .endSpec()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "services", "team-a", "web-svc");

    JsonNode sections = detail.get("sections");
    assertThat(sections.get("type").asString()).isEqualTo("ClusterIP");
    assertThat(sections.get("clusterIP").asString()).isEqualTo("10.96.0.42");
    JsonNode ports = sections.get("ports");
    assertThat(ports).hasSize(2);
    JsonNode http = ports.get(0);
    assertThat(http.get("name").asString()).isEqualTo("http");
    assertThat(http.get("port").asInt()).isEqualTo(80);
    assertThat(http.get("targetPort").asString()).isEqualTo("8080");
    assertThat(http.get("protocol").asString()).isEqualTo("TCP");
    JsonNode https = ports.get(1);
    assertThat(https.get("name").asString()).isEqualTo("https");
    assertThat(https.get("port").asInt()).isEqualTo(443);

    // services declare the endpoints related-tab (ConOps D5)
    assertThat(detail.get("tabs"))
        .anySatisfy(t -> assertThat(t.asString()).isEqualTo("endpoints"));
  }

  @Test
  void node_detail_sections_carry_capacity_allocatable_addresses_taints() {
    adminClient
        .nodes()
        .resource(
            new NodeBuilder()
                .withNewMetadata()
                .withName("node-cap")
                .endMetadata()
                .withNewSpec()
                .addNewTaint()
                .withKey("dedicated")
                .withValue("gpu")
                .withEffect("NoSchedule")
                .endTaint()
                .endSpec()
                .withNewStatus()
                .withCapacity(
                    Map.of("cpu", new Quantity("4"), "memory", new Quantity("16Gi")))
                .withAllocatable(Map.of("cpu", new Quantity("3800m")))
                .addNewAddress()
                .withType("InternalIP")
                .withAddress("10.0.0.10")
                .endAddress()
                .endStatus()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "nodes", "_all", "node-cap");

    JsonNode sections = detail.get("sections");
    assertThat(sections.get("capacity").get("cpu").asString()).isEqualTo("4");
    assertThat(sections.get("capacity").get("memory").asString()).isEqualTo("16Gi");
    assertThat(sections.get("allocatable").get("cpu").asString()).isEqualTo("3800m");
    JsonNode address = sections.get("addresses").get(0);
    assertThat(address.get("type").asString()).isEqualTo("InternalIP");
    assertThat(address.get("address").asString()).isEqualTo("10.0.0.10");
    JsonNode taint = sections.get("taints").get(0);
    assertThat(taint.get("key").asString()).isEqualTo("dedicated");
    assertThat(taint.get("value").asString()).isEqualTo("gpu");
    assertThat(taint.get("effect").asString()).isEqualTo("NoSchedule");
  }

  @Test
  void events_are_scoped_to_the_involved_object() {
    createPodWeb("web-scoped");
    // involved-object match -> included
    createEvent("evt-scoped", "Pod", "team-a", "web-scoped", "Normal", "Started", "started container");
    // same kind, different name -> excluded
    createEvent("evt-other-pod", "Pod", "team-a", "other", "Normal", "Started", "other pod");
    // same name, different kind -> excluded
    createEvent("evt-svc", "Service", "team-a", "web-scoped", "Normal", "Created", "service web");
    // same name+kind, different namespace -> excluded
    createEvent("evt-other-ns", "Pod", "team-b", "web-scoped", "Normal", "Started", "other ns");

    await(
        "involved-object event visible",
        Duration.ofSeconds(15),
        () ->
            eventNames(detailAwaited("ctx", "pods", "team-a", "web-scoped"))
                .contains("evt-scoped"));

    JsonNode detail = detailAwaited("ctx", "pods", "team-a", "web-scoped");
    assertThat(eventNames(detail))
        .as("only events whose involvedObject matches (kind, namespace, name)")
        .contains("evt-scoped")
        .doesNotContain("evt-other-pod", "evt-svc", "evt-other-ns");
  }

  @Test
  void cluster_scoped_kind_ignores_the_namespace_segment() {
    adminClient
        .nodes()
        .resource(
            new NodeBuilder()
                .withNewMetadata()
                .withName("node-1")
                .endMetadata()
                .build())
        .create();

    JsonNode detail = detailAwaited("ctx", "nodes", "_all", "node-1");
    assertThat(detail.get("kindName").asString()).isEqualTo("Node");
    assertThat(detail.get("namespace").isNull()).isTrue();
    assertThat(detail.get("name").asString()).isEqualTo("node-1");

    // metadata block present with empty maps/lists; no status.conditions ->
    // empty conditions array (absent -> empty list, not an error)
    assertThat(detail.get("metadata").get("labels").isObject()).isTrue();
    assertThat(detail.get("metadata").get("labels")).isEmpty();
    assertThat(detail.get("metadata").get("ownerReferences")).isEmpty();
    assertThat(detail.get("conditions").isArray()).isTrue();
    assertThat(detail.get("conditions")).isEmpty();
  }

  @Test
  void missing_object_is_404() {
    createPodWeb("web-404");
    ResponseEntity<JsonNode> response =
        detailResponse("ctx", "pods", "team-a", "does-not-exist");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }
}
