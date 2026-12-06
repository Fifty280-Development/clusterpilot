package io.github.fifty280.cluster.pilot.crd;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCr;
import static io.github.fifty280.cluster.pilot.crd.CrdFixtures.widgetCrdWithColumns;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.diff.DiffService;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.apiextensions.v1.CustomResourceDefinition;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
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
 * REQ-104.3 — dynamic-kind read path end to end: a discovered CRD's custom
 * resources list through the generic table endpoint (registry-derived
 * columns, {@code additionalPrinterColumns} included), detail/YAML resolve
 * through the same dynamic-informer seam, a {@code resources} WS
 * subscription demand-starts the CR informer and carries normalized delta
 * rows, and deleting the CRD tears the pipeline down (kind 404s, informer
 * dropped, deltas stop).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class DynamicResourceIT {

  private static final Duration TIMEOUT = Duration.ofSeconds(15);
  private static final ObjectMapper MAPPER = new ObjectMapper();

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
  private WsTestClient ws;

  @BeforeEach
  void connectCluster() {
    admin = cluster.createClient();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    assertThat(connections.session("ctx")).isPresent();
    ws = WsTestClient.connect(port);
  }

  @AfterEach
  void tearDown() throws IOException {
    if (ws != null) {
      ws.close();
    }
    // Best-effort CR/CRD cleanup — the mock cluster is shared across tests,
    // and leftover CRs would replay as add deltas on the next test's informer.
    try {
      admin.genericKubernetesResources(WIDGET_RDC).inAnyNamespace().delete();
    } catch (RuntimeException ignored) {
      // the CRD may already be gone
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

  private void createCrd(CustomResourceDefinition crd) {
    admin.apiextensions().v1().customResourceDefinitions().resource(crd).create();
  }

  private void deleteCrd(String name) {
    admin.apiextensions().v1().customResourceDefinitions().withName(name).delete();
  }

  private void awaitRegistered(String key) {
    await("KindDef for " + key + " registered", TIMEOUT, () -> registry.resolve(key).isPresent());
  }

  private void awaitDeregistered(String key) {
    await("KindDef for " + key + " deregistered", TIMEOUT, () -> registry.resolve(key).isEmpty());
  }

  private ResourceDefinitionContext rdcOf(String key) {
    return registry.resolve(key).orElseThrow().rdc();
  }

  private void createCr(ResourceDefinitionContext rdc, String name, String namespace) {
    admin
        .genericKubernetesResources(rdc)
        .inNamespace(namespace)
        .resource(widgetCr(name, namespace))
        .create();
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
        TIMEOUT,
        () -> {
          model[0] = table(context, kind, namespace);
          return StreamSupport.stream(model[0].get("rows").spliterator(), false)
              .anyMatch(r -> name.equals(r.get("name").asString()));
        });
    return model[0];
  }

  private static JsonNode rowNamed(JsonNode model, String name) {
    return StreamSupport.stream(model.get("rows").spliterator(), false)
        .filter(r -> name.equals(r.get("name").asString()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no row named " + name + " in " + model));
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

  private void subscribeResources(String context, String kind) throws IOException {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "subscribe");
    node.put("channel", "resources");
    node.put("context", context);
    node.put("kind", kind);
    ws.send(node.toString());
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asString()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asString()).isEqualTo("resources");
    assertThat(ack.get("kind").asString()).isEqualTo(kind);
  }

  /**
   * Poll until a {@code resource-delta} frame for {@code name} arrives. The
   * informer's initial list replays every CR the shared mock still holds, so
   * stale objects can produce deltas ahead of the one under test.
   */
  private JsonNode nextDeltaFor(String name) {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.pollFrame(Duration.ofMillis(200));
      if (frame != null
          && "resource-delta".equals(frame.path("type").asString())
          && name.equals(frame.path("payload").path("name").asString())) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for resource-delta for " + name);
  }

  // ------------------------------------------------------------------ tests

  @Test
  void list_crs_via_generic_table() {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");

    ResourceDefinitionContext rdc = rdcOf("widgets.example.com");
    createCr(rdc, "w-1", "team-a");
    createCr(rdc, "w-2", "team-b");

    JsonNode model = tableAwaitingRow("ctx", "widgets.example.com", null, "w-1");

    assertThat(model.get("context").asString()).isEqualTo("ctx");
    assertThat(model.get("kind").asString()).isEqualTo("widgets.example.com");
    // Framing + additionalPrinterColumns from the CRD's storage version.
    assertThat(columnKeys(model))
        .containsExactly("kind", "name", "namespace", "replicas", "phase", "ready", "since", "age");

    JsonNode row = rowNamed(model, "w-1");
    assertThat(row.get("namespace").asString()).isEqualTo("team-a");
    assertThat(cell(row, "kind").get("value").asString()).isEqualTo("Widget");
    assertThat(cell(row, "replicas").get("type").asString()).isEqualTo("number");
    assertThat(cell(row, "replicas").get("value").asLong()).isEqualTo(3);
    assertThat(cell(row, "phase").get("value").asString()).isEqualTo("Active");
    assertThat(cell(row, "ready").get("value").asString()).isEqualTo("true");
    assertThat(cell(row, "since").get("type").asString()).isEqualTo("age");

    // The second CR lands under the same kind; the bare plural resolves the
    // dynamic def through its alias, like a static plural would.
    assertThat(rowNamed(tableAwaitingRow("ctx", "widgets", null, "w-2"), "w-2")
            .get("namespace").asString())
        .isEqualTo("team-b");

    // Namespace filter applies to dynamic kinds the same as static ones.
    JsonNode filtered = tableAwaitingRow("ctx", "widgets.example.com", "team-a", "w-1");
    assertThat(filtered.get("rows"))
        .allSatisfy(r -> assertThat(r.get("namespace").asString()).isEqualTo("team-a"));
    assertThat(
            StreamSupport.stream(filtered.get("rows").spliterator(), false)
                .anyMatch(r -> "w-2".equals(r.get("name").asString())))
        .as("other namespaces filtered out")
        .isFalse();
  }

  @Test
  void watch_subscription_delivers_cr_deltas_with_row_payload() throws Exception {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");

    // No explicit informer start — the delta bridge must demand-start the
    // dynamic informer (via the def's RDC) on first subscription.
    subscribeResources("ctx", "widgets.example.com");

    createCr(rdcOf("widgets.example.com"), "w-live", "team-a");

    JsonNode frame = nextDeltaFor("w-live");
    assertThat(frame.get("context").asString()).isEqualTo("ctx");
    assertThat(frame.get("kind").asString()).isEqualTo("widgets.example.com");
    assertThat(frame.get("namespace").asString()).isEqualTo("team-a");
    assertThat(frame.get("payload").get("action").asString()).isEqualTo("add");
    assertThat(frame.get("payload").get("name").asString()).isEqualTo("w-live");

    // The delta carries the same normalized row the table returns (REQ-104.3)
    // — the UI patches rows in place without kind-specific code.
    JsonNode row = frame.get("payload").get("row");
    assertThat(row).as("delta payload carries the normalized table row").isNotNull();
    assertThat(row.get("context").asString()).isEqualTo("ctx");
    assertThat(row.get("name").asString()).isEqualTo("w-live");
    assertThat(cell(row, "kind").get("value").asString()).isEqualTo("Widget");
    assertThat(cell(row, "replicas").get("value").asLong()).isEqualTo(3);
    assertThat(cell(row, "phase").get("value").asString()).isEqualTo("Active");
  }

  @Test
  void detail_yaml_and_delete_paths_resolve_dynamic_kinds() {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");
    createCr(rdcOf("widgets.example.com"), "w-det", "team-a");
    // Proves the CR is in the dynamic informer store before the reads below.
    tableAwaitingRow("ctx", "widgets.example.com", null, "w-det");

    // Detail: the object comes from the RDC informer store (not a typed
    // informer — GenericKubernetesResource.class cannot key this kind), and
    // the overview carries the CRD's printer columns.
    ResponseEntity<JsonNode> detail =
        rest.getForEntity(
            url("/api/clusters/ctx/kinds/widgets.example.com/team-a/w-det/detail"),
            JsonNode.class);
    assertThat(detail.getStatusCode()).as("detail -> 2xx").isEqualTo(HttpStatus.OK);
    JsonNode d = detail.getBody();
    assertThat(d.get("kind").asString()).isEqualTo("widgets.example.com");
    assertThat(d.get("kindName").asString()).isEqualTo("Widget");
    assertThat(d.get("namespace").asString()).isEqualTo("team-a");
    // The mock assigns its own uid — assert the DTO round-trips the live one.
    String liveUid =
        admin
            .genericKubernetesResources(WIDGET_RDC)
            .inNamespace("team-a")
            .withName("w-det")
            .get()
            .getMetadata()
            .getUid();
    assertThat(d.get("uid").asString()).isEqualTo(liveUid);
    assertThat(d.get("yaml").asString()).contains("kind: \"Widget\"");
    JsonNode replicas =
        StreamSupport.stream(d.get("overview").spliterator(), false)
            .filter(f -> "replicas".equals(f.get("key").asString()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no replicas overview field in " + d));
    assertThat(replicas.get("value").get("value").asLong()).isEqualTo(3);

    // YAML GET: the live document goes through the generic-resources
    // operation bound to the CRD's group/version/plural.
    ResponseEntity<JsonNode> yaml =
        rest.getForEntity(
            url("/api/clusters/ctx/kinds/widgets.example.com/w-det/yaml?namespace=team-a"),
            JsonNode.class);
    assertThat(yaml.getStatusCode()).as("yaml -> 2xx").isEqualTo(HttpStatus.OK);
    assertThat(yaml.getBody().get("yaml").asString())
        .contains("kind: \"Widget\"")
        .contains("name: \"w-det\"")
        .contains("namespace: \"team-a\"");

    // Delete action: valid on every registered kind — dynamic kinds route
    // through the same def-aware operation.
    ResponseEntity<JsonNode> del =
        rest.postForEntity(
            url("/api/clusters/ctx/kinds/widgets.example.com/team-a/w-det/delete"),
            Map.of("propagationPolicy", "Background"),
            JsonNode.class);
    assertThat(del.getStatusCode()).as("delete -> 2xx").isEqualTo(HttpStatus.OK);
    assertThat(del.getBody().get("success").asBoolean())
        .as("delete result: %s", del.getBody())
        .isTrue();
    assertThat(del.getBody().get("kind").asString()).isEqualTo("widgets.example.com");

    // The deleted object no longer resolves.
    ResponseEntity<String> gone =
        rest.getForEntity(
            url("/api/clusters/ctx/kinds/widgets.example.com/w-det/yaml?namespace=team-a"),
            String.class);
    assertThat(gone.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void diff_routes_dynamic_kinds_through_the_rdc_operation() {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");
    ResourceDefinitionContext rdc = rdcOf("widgets.example.com");
    createCr(rdc, "w-src", "team-a");
    createCr(rdc, "w-tgt", "team-a");

    // FIX-review-crd-list-watch F-1: /diff must bind the operation via
    // def.operation(client) — client.resources(GenericKubernetesResource.class)
    // has no group/version/plural to bind and 502'd every dynamic-kind diff.
    ResponseEntity<JsonNode> liveDiff =
        rest.getForEntity(
            url("/api/clusters/ctx/diff?kind=widgets.example.com&namespace=team-a"
                + "&name=w-src&targetName=w-tgt"),
            JsonNode.class);
    assertThat(liveDiff.getStatusCode())
        .as("live-vs-live diff on a CR kind -> 2xx (body: %s)", liveDiff.getBody())
        .isEqualTo(HttpStatus.OK);
    JsonNode source = liveDiff.getBody().get("source");
    assertThat(source.get("name").asString()).isEqualTo("w-src");
    assertThat(source.get("yaml").asString())
        .contains("w-src")
        .contains("kind: \"Widget\"")
        .doesNotContain("status:");
    assertThat(liveDiff.getBody().get("target").get("yaml").asString()).contains("w-tgt");

    // The last-applied target resolves for CRs the same way — the embedded
    // JSON parses into a normalized YAML document.
    GenericKubernetesResource applied = widgetCr("w-app", "team-a");
    applied
        .getMetadata()
        .setAnnotations(
            Map.of(
                DiffService.LAST_APPLIED_ANNOTATION,
                "{\"apiVersion\":\"example.com/v1\",\"kind\":\"Widget\","
                    + "\"metadata\":{\"name\":\"w-app\",\"namespace\":\"team-a\"},"
                    + "\"spec\":{\"replicas\":1}}"));
    admin.genericKubernetesResources(rdc).inNamespace("team-a").resource(applied).create();

    ResponseEntity<JsonNode> appliedDiff =
        rest.getForEntity(
            url("/api/clusters/ctx/diff?kind=widgets.example.com&namespace=team-a"
                + "&name=w-app&target=last-applied"),
            JsonNode.class);
    assertThat(appliedDiff.getStatusCode())
        .as("last-applied diff on a CR kind -> 2xx (body: %s)", appliedDiff.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(appliedDiff.getBody().get("target").get("yaml").asString())
        .contains("replicas: 1")
        .doesNotContain("last-applied-configuration");
  }

  @Test
  void watch_subscription_resumes_after_crd_delete_recreate() throws Exception {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");

    subscribeResources("ctx", "widgets.example.com");
    createCr(rdcOf("widgets.example.com"), "w-before", "team-a");
    nextDeltaFor("w-before");

    ResourceDefinitionContext rdc = rdcOf("widgets.example.com");
    String watchKey = ClusterSession.kindKey(rdc);
    ClusterSession session = connections.session("ctx").orElseThrow();

    deleteCrd("widgets.example.com");
    awaitDeregistered("widgets.example.com");
    await(
        "CR informer for " + watchKey + " dropped",
        TIMEOUT,
        () -> !session.informerKeys().contains(watchKey));

    // Recreate the same CRD — the subscription's delta listener survived the
    // drop, so re-registration must demand-restart the informer or deltas stay
    // silent until resubscribe (FIX-review-crd-list-watch minor-2). The test
    // deliberately never calls session.informer() itself — that would mask
    // the missing restart by demand-starting the informer from the test.
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");
    await(
        "CR informer for " + watchKey + " restarted on re-registration",
        TIMEOUT,
        () -> session.informerKeys().contains(watchKey));

    // A create landing between the restarted informer's LIST and its WATCH
    // could be missed — retry-create inside the delta window so the leg
    // stays deterministic.
    JsonNode frame = null;
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    for (int i = 0; frame == null && System.nanoTime() < deadline; i++) {
      String name = "w-after-" + i;
      createCr(rdcOf("widgets.example.com"), name, "team-a");
      long attemptDeadline = System.nanoTime() + timeout(Duration.ofSeconds(2)).toNanos();
      while (frame == null && System.nanoTime() < attemptDeadline) {
        JsonNode f = ws.pollFrame(Duration.ofMillis(200));
        if (f != null
            && "resource-delta".equals(f.path("type").asString())
            && name.equals(f.path("payload").path("name").asString())) {
          frame = f;
        }
      }
    }
    assertThat(frame)
        .as("resource-delta resumes for a live subscription after CRD recreate")
        .isNotNull();
    assertThat(frame.get("kind").asString()).isEqualTo("widgets.example.com");
    assertThat(frame.get("payload").get("action").asString()).isEqualTo("add");
  }

  @Test
  void crd_delete_tears_down_informer_and_stops_deltas() throws Exception {
    createCrd(widgetCrdWithColumns());
    awaitRegistered("widgets.example.com");
    ResourceDefinitionContext rdc = rdcOf("widgets.example.com");
    String watchKey = ClusterSession.kindKey(rdc);

    // Prove the delta pipeline is live before the teardown assertion.
    subscribeResources("ctx", "widgets.example.com");
    createCr(rdc, "w-gone", "team-a");
    nextDeltaFor("w-gone");
    ClusterSession session = connections.session("ctx").orElseThrow();
    await("CR informer started", TIMEOUT, () -> session.informerKeys().contains(watchKey));

    deleteCrd("widgets.example.com");

    // REQ-104.3 teardown leg: discovery deregisters the kind AND drops the
    // session's CR informer — no zombie group/version/plural watch survives.
    awaitDeregistered("widgets.example.com");
    await(
        "CR informer for " + watchKey + " dropped",
        TIMEOUT,
        () -> !session.informerKeys().contains(watchKey));

    // The kind is gone: the generic table endpoint 404s.
    ResponseEntity<String> gone =
        rest.getForEntity(
            url("/api/clusters/ctx/kinds/widgets.example.com/table"), String.class);
    assertThat(gone.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    // Deltas already in flight may still land — drain them, then prove no
    // new deltas flow by writing a CR the dead informer cannot see. (The mock
    // may still accept the write; either way the informer is gone.)
    Thread.sleep(300);
    while (ws.pollFrame(Duration.ofMillis(50)) != null) {
      // drain in-flight frames
    }
    try {
      admin
          .genericKubernetesResources(rdc)
          .inNamespace("team-a")
          .resource(widgetCr("w-late", "team-a"))
          .create();
    } catch (RuntimeException ignored) {
      // a stricter mock may reject writes for a deleted CRD — the poll below
      // is what actually asserts the informer is gone
    }
    assertThat(ws.pollFrame(Duration.ofSeconds(1)))
        .as("no resource-delta frames after the CRD's informer was dropped")
        .isNull();
  }
}
