package io.github.fifty280.cluster.pilot.crd;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCr;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCrdWithColumns;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.fabric8.kubernetes.api.model.EventBuilder;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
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
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-104.4 — dynamic-kind detail/YAML/actions end to end: a discovered CRD's
 * custom resource drives the same detail DTO built-in kinds produce
 * ({overview, yaml, events, tabs} — involved-object events matched by
 * kind/name/namespace included), the YAML get → diff-preview → apply
 * round-trip edits the live CR through the CRD's generic-resources operation,
 * and delete removes it. Class-gated actions (scale, restart) keep rejecting
 * dynamic kinds — their supported sets hold concrete model classes.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class DynamicDetailIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(15);
  private static final String KIND = "widgets.example.com";

  /** YAML reader/writer for editing the fetched document inside the test. */
  private static final YAMLMapper YAML = new YAMLMapper();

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
  @Autowired KindRegistry registry;
  @Autowired io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager connections;

  /** The widgets CRD's g/v/p — fixed, so usable for cleanup after the def is gone. */
  private static final ResourceDefinitionContext WIDGET_RDC =
      new ResourceDefinitionContext.Builder()
          .withGroup("example.com")
          .withVersion("v1")
          .withPlural("widgets")
          .withKind("Widget")
          .withNamespaced(true)
          .build();

  private KubernetesClient admin;

  @BeforeEach
  void connectCluster() {
    admin = cluster.createClient();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    assertThat(connections.session("ctx")).isPresent();
  }

  @AfterEach
  void tearDown() {
    // Best-effort cleanup — the mock cluster is shared across tests.
    try {
      admin.genericKubernetesResources(WIDGET_RDC).inAnyNamespace().delete();
    } catch (RuntimeException ignored) {
      // the CRD may already be gone
    }
    try {
      admin.v1().events().inAnyNamespace().delete();
    } catch (RuntimeException ignored) {
      // events may already be gone
    }
    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .withName("widgets.example.com")
        .delete();
    admin.close();
    try {
      rest.postForEntity(url("/api/clusters/ctx/disconnect"), null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  // ------------------------------------------------------------------ helpers

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private void createCrd() {
    admin
        .apiextensions()
        .v1()
        .customResourceDefinitions()
        .resource(widgetCrdWithColumns())
        .create();
  }

  private void awaitRegistered() {
    await("KindDef for " + KIND + " registered", TIMEOUT, () -> registry.resolve(KIND).isPresent());
  }

  private ResourceDefinitionContext rdc() {
    return registry.resolve(KIND).orElseThrow().rdc();
  }

  private void createCr(String name, String namespace) {
    admin
        .genericKubernetesResources(rdc())
        .inNamespace(namespace)
        .resource(widgetCr(name, namespace))
        .create();
  }

  private void createEvent(
      String name, String objKind, String ns, String objName, String type, String reason,
      String message) {
    admin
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
                .withCount(2)
                .withFirstTimestamp("2026-11-15T10:00:00Z")
                .withLastTimestamp("2026-11-15T10:05:00Z")
                .build())
        .create();
  }

  private ResponseEntity<JsonNode> detailResponse(String kind, String namespace, String name) {
    return rest.getForEntity(
        url("/api/clusters/ctx/kinds/" + kind + "/" + namespace + "/" + name + "/detail"),
        JsonNode.class);
  }

  /**
   * Polls detail until it answers 2xx AND {@code condition} holds — the CR
   * informer and the shared events informer both sync asynchronously.
   */
  private JsonNode detailAwaited(
      String kind, String namespace, String name, java.util.function.Predicate<JsonNode> condition) {
    JsonNode[] body = new JsonNode[1];
    await(
        "detail for " + kind + "/" + namespace + "/" + name,
        TIMEOUT,
        () -> {
          ResponseEntity<JsonNode> response = detailResponse(kind, namespace, name);
          if (!response.getStatusCode().is2xxSuccessful()) {
            return false;
          }
          body[0] = response.getBody();
          return condition.test(body[0]);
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

  /**
   * {@code .../kinds/{kind}/{name}/yaml?namespace={ns}} — the YamlController
   * routes take the namespace as a query param (unlike the detail/action
   * routes where it's a path segment).
   */
  private String yamlPath(String kind, String name, String namespace) {
    return "/api/clusters/ctx/kinds/" + kind + "/" + name + "/yaml?namespace=" + namespace;
  }

  private String diffPath(String kind, String name, String namespace) {
    return "/api/clusters/ctx/kinds/" + kind + "/" + name + "/yaml/diff?namespace=" + namespace;
  }

  // ------------------------------------------------------------------ tests

  @Test
  void detail_returns_overview_yaml_events_and_tabs() {
    createCrd();
    awaitRegistered();
    createCr("w-det", "team-a");
    // Involved-object match (kind string + name + namespace) — included.
    createEvent(
        "evt-widget", "Widget", "team-a", "w-det", "Normal", "Reconciled", "widget reconciled");
    // Same name, wrong kind string — excluded.
    createEvent(
        "evt-other-kind", "Gadget", "team-a", "w-det", "Normal", "Reconciled", "not a widget");

    JsonNode detail =
        detailAwaited(KIND, "team-a", "w-det", d -> eventNames(d).contains("evt-widget"));

    // The detail DTO shape is the same one built-in kinds return.
    assertThat(detail.get("context").asString()).isEqualTo("ctx");
    assertThat(detail.get("kind").asString()).isEqualTo(KIND);
    assertThat(detail.get("kindName").asString()).isEqualTo("Widget");
    assertThat(detail.get("namespace").asString()).isEqualTo("team-a");
    assertThat(detail.get("name").asString()).isEqualTo("w-det");
    assertThat(detail.get("uid").asString()).isNotBlank();

    // overview: labeled fields — the CRD's additionalPrinterColumns included.
    assertThat(overviewField(detail, "kind").get("value").get("value").asString())
        .isEqualTo("Widget");
    assertThat(overviewField(detail, "replicas").get("value").get("value").asLong())
        .isEqualTo(3);
    assertThat(overviewField(detail, "phase").get("value").get("value").asString())
        .isEqualTo("Active");

    // yaml: the cached object serialized — round-trips its identity.
    assertThat(detail.get("yaml").asString())
        .contains("kind: \"Widget\"")
        .contains("name: \"w-det\"")
        .contains("namespace: \"team-a\"");

    // events: involvedObject matching is name/kind-string based — the CR's
    // kind name "Widget" matches even though no typed Widget class exists.
    JsonNode event =
        StreamSupport.stream(detail.get("events").spliterator(), false)
            .filter(e -> "evt-widget".equals(e.get("name").asString()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("involved event missing: " + detail));
    assertThat(event.get("type").asString()).isEqualTo("Normal");
    assertThat(event.get("reason").asString()).isEqualTo("Reconciled");
    assertThat(event.get("message").asString()).isEqualTo("widget reconciled");
    assertThat(event.get("object").asString()).isEqualTo("Widget/w-det");
    assertThat(eventNames(detail)).doesNotContain("evt-other-kind");

    // tabs: the field is present; dynamic kinds declare no kind-specific tabs.
    assertThat(detail.get("tabs").isArray()).isTrue();
    assertThat(detail.get("tabs").size()).isZero();
  }

  @Test
  void detail_metadata_and_conditions_work_for_crds() {
    createCrd();
    awaitRegistered();

    // A widget CR carrying labels and a status.conditions array — the
    // detail DTO must read both without any typed Widget class.
    GenericKubernetesResource cr = widgetCr("w-meta", "team-a");
    cr.getMetadata().setLabels(Map.of("app", "widget-app"));
    Map<String, Object> props = cr.getAdditionalProperties();
    props.put(
        "status",
        Map.of(
            "phase", "Active",
            "ready", true,
            "since", "2026-11-14T10:05:00Z",
            "conditions",
                List.of(
                    Map.of(
                        "type", "Ready",
                        "status", "True",
                        "reason", "Reconciled",
                        "lastTransitionTime", "2026-11-14T10:05:00Z"))));
    admin.genericKubernetesResources(rdc()).inNamespace("team-a").resource(cr).create();

    JsonNode detail =
        detailAwaited(
            KIND,
            "team-a",
            "w-meta",
            d ->
                d.get("metadata") != null
                    && d.get("metadata").get("labels") != null
                    && d.get("metadata").get("labels").has("app"));

    assertThat(detail.get("metadata").get("labels").get("app").asString())
        .isEqualTo("widget-app");
    assertThat(detail.get("metadata").get("ownerReferences")).isEmpty();

    // The generic /status/conditions JSON-path read reaches into a CR's
    // additionalProperties just like a typed kind's status.
    JsonNode ready = conditionOf(detail, "Ready");
    assertThat(ready.get("status").asString()).isEqualTo("True");
    assertThat(ready.get("reason").asString()).isEqualTo("Reconciled");
    assertThat(ready.get("lastTransitionTime").asString()).isEqualTo("2026-11-14T10:05:00Z");
  }

  @Test
  void yaml_get_diff_preview_and_apply_on_custom_resource() throws Exception {
    createCrd();
    awaitRegistered();
    createCr("w-edit", "team-a");

    // GET the live document — the generic-resources operation bound to the
    // CRD's group/version/plural (not an informer read).
    String liveYaml;
    {
      JsonNode[] doc = new JsonNode[1];
      await(
          "yaml for w-edit retrievable",
          TIMEOUT,
          () -> {
            ResponseEntity<JsonNode> response =
                rest.getForEntity(url(yamlPath(KIND, "w-edit", "team-a")), JsonNode.class);
            if (!response.getStatusCode().is2xxSuccessful()) {
              return false;
            }
            doc[0] = response.getBody();
            return true;
          });
      liveYaml = doc[0].get("yaml").asString();
    }
    assertThat(liveYaml)
        .contains("kind: \"Widget\"")
        .contains("name: \"w-edit\"")
        .contains("replicas: 3");

    // The edit flow: take the fetched document, change spec.replicas 3 → 5,
    // preview the diff, then apply the previewed patch document back.
    ObjectNode submitted = (ObjectNode) YAML.readTree(liveYaml);
    ((ObjectNode) submitted.get("spec")).put("replicas", 5);

    ResponseEntity<JsonNode> preview =
        rest.postForEntity(
            url(diffPath(KIND, "w-edit", "team-a")),
            Map.of("yaml", YAML.writeValueAsString(submitted)),
            JsonNode.class);
    assertThat(preview.getStatusCode())
        .as("diff preview -> 2xx (body: %s)", preview.getBody())
        .isEqualTo(HttpStatus.OK);
    JsonNode previewBody = preview.getBody();
    assertThat(previewBody.get("changed").asBoolean()).isTrue();
    // The merge patch carries only the changed field — managed metadata and
    // status are normalized away before the diff runs.
    JsonNode patch = previewBody.get("patch");
    assertThat(patch.propertyNames()).containsExactly("spec");
    assertThat(patch.get("spec").get("replicas").asInt()).isEqualTo(5);
    assertThat(previewBody.get("diff").asString()).contains("@@").contains("replicas");

    ResponseEntity<JsonNode> applied =
        rest.exchange(
            url(yamlPath(KIND, "w-edit", "team-a")),
            HttpMethod.PATCH,
            new HttpEntity<>(Map.of("patch", patch)),
            JsonNode.class);
    assertThat(applied.getStatusCode())
        .as("apply -> 2xx (body: %s)", applied.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(applied.getBody().get("yaml").asString()).contains("replicas: 5");

    // The change actually landed on the live CR.
    GenericKubernetesResource live =
        admin.genericKubernetesResources(WIDGET_RDC).inNamespace("team-a").withName("w-edit").get();
    @SuppressWarnings("unchecked")
    Map<String, Object> spec = (Map<String, Object>) live.getAdditionalProperties().get("spec");
    assertThat(((Number) spec.get("replicas")).intValue()).isEqualTo(5);
  }

  @Test
  void delete_removes_custom_resource() {
    createCrd();
    awaitRegistered();
    createCr("w-del", "team-a");

    ResponseEntity<JsonNode> deleted =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/" + KIND + "/team-a/w-del/delete"),
            Map.of("propagationPolicy", "Background"),
            JsonNode.class);
    assertThat(deleted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(deleted.getBody().get("success").asBoolean())
        .as("delete result: %s", deleted.getBody())
        .isTrue();
    assertThat(deleted.getBody().get("kind").asString()).isEqualTo(KIND);

    // Gone from the cluster and from the endpoint.
    assertThat(
            admin
                .genericKubernetesResources(WIDGET_RDC)
                .inNamespace("team-a")
                .withName("w-del")
                .get())
        .isNull();
    ResponseEntity<String> gone =
        rest.getForEntity(url(yamlPath(KIND, "w-del", "team-a")), String.class);
    assertThat(gone.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void scale_and_restart_reject_dynamic_kinds() {
    createCrd();
    awaitRegistered();
    createCr("w-ops", "team-a");

    // Scale/restart stay class-gated: their supported sets hold concrete
    // workload classes, and a dynamic def's type is GenericKubernetesResource.
    ResponseEntity<JsonNode> scaled =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/" + KIND + "/team-a/w-ops/scale"),
            Map.of("replicas", 5),
            JsonNode.class);
    assertThat(scaled.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(scaled.getBody().get("error").asString()).contains("not supported");

    ResponseEntity<JsonNode> restarted =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/" + KIND + "/team-a/w-ops/restart"),
            null,
            JsonNode.class);
    assertThat(restarted.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(restarted.getBody().get("error").asString()).contains("not supported");

    // The rejects happened before any cluster write — the CR is untouched.
    GenericKubernetesResource live =
        admin.genericKubernetesResources(WIDGET_RDC).inNamespace("team-a").withName("w-ops").get();
    @SuppressWarnings("unchecked")
    Map<String, Object> spec = (Map<String, Object>) live.getAdditionalProperties().get("spec");
    assertThat(((Number) spec.get("replicas")).intValue()).isEqualTo(3);
  }
}
