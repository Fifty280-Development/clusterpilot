package io.github.fifty280.cluster.pilot.diff;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.diff.DiffService.DiffOptions;
import io.github.fifty280.cluster.pilot.diff.DiffService.DiffTarget;
import io.github.fifty280.cluster.pilot.diff.DiffService.DiffTargetNotFoundException;
import io.github.fifty280.cluster.pilot.diff.DiffService.Ref;
import io.github.fifty280.cluster.pilot.diff.dto.DiffDocuments;
import io.github.fifty280.cluster.pilot.resource.ResourceService.UnknownKindException;
import io.github.fifty280.cluster.pilot.yaml.YamlService.ObjectNotFoundException;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-103.1 — {@code DiffService} resolves the two documents of a resource
 * diff: the live source object plus either another live object (any connected
 * context/namespace/kind/name) or the source's
 * {@code kubectl.kubernetes.io/last-applied-configuration} annotation. Both
 * sides are normalized — {@code status} and API-server bookkeeping dropped —
 * so the pair diffs on meaningful content. A missing object on either side,
 * or a missing annotation, is a structured 404 signal, never an empty doc.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class DiffServiceIT {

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
  @Autowired DiffService diffService;

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    rest.postForEntity(
        "http://127.0.0.1:" + port + "/api/clusters/ctx/connect",
        Map.of("protection", "OPEN"),
        String.class);
  }

  @AfterEach
  void tearDown() {
    adminClient.close();
    try {
      rest.postForEntity(
          "http://127.0.0.1:" + port + "/api/clusters/ctx/disconnect", null, String.class);
    } catch (RuntimeException ignored) {
      // already disconnected by the test
    }
  }

  private void createConfigMap(String name, String namespace, Map<String, String> data) {
    createConfigMap(name, namespace, data, null, Map.of(), Map.of());
  }

  private void createConfigMap(
      String name, String namespace, Map<String, String> data, String lastAppliedJson) {
    createConfigMap(name, namespace, data, lastAppliedJson, Map.of(), Map.of());
  }

  private void createConfigMap(
      String name,
      String namespace,
      Map<String, String> data,
      String lastAppliedJson,
      Map<String, String> labels,
      Map<String, String> annotations) {
    var builder =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace(namespace)
            .withLabels(labels)
            .withAnnotations(annotations)
            .endMetadata()
            .withData(data);
    if (lastAppliedJson != null) {
      builder
          .editMetadata()
          .addToAnnotations(
              "kubectl.kubernetes.io/last-applied-configuration", lastAppliedJson)
          .endMetadata();
    }
    adminClient.configMaps().inNamespace(namespace).resource(builder.build()).create();
    await(
        "configmap " + name + " retrievable",
        Duration.ofSeconds(10),
        () -> adminClient.configMaps().inNamespace(namespace).withName(name).get() != null);
  }

  private static Ref ref(String kind, String namespace, String name) {
    return new Ref("ctx", kind, namespace, name);
  }

  /** Emit a normalized YAML doc as a tree — JsonNode equality is order-insensitive. */
  private static JsonNode yamlTree(String yamlDoc) {
    try {
      return new YAMLMapper().readTree(yamlDoc);
    } catch (JacksonException e) {
      throw new AssertionError("document did not parse as YAML: " + yamlDoc, e);
    }
  }

  private static Set<String> fieldNames(JsonNode node) {
    Set<String> names = new LinkedHashSet<>();
    node.propertyNames().forEach(names::add);
    return names;
  }

  // ------------------------------------------------------------------ tests

  /** Two live objects differing in one field → two normalized YAML documents. */
  @Test
  void live_vs_live_returns_two_yaml_docs() {
    createConfigMap("cm-src", "team-a", Map.of("a", "1", "b", "2"));
    createConfigMap("cm-tgt", "team-a", Map.of("a", "9", "b", "2"));

    DiffDocuments docs =
        diffService.diff(
            ref("configmaps", "team-a", "cm-src"),
            new DiffTarget.Live(ref("configmaps", "team-a", "cm-tgt")));

    assertThat(docs.source().context()).isEqualTo("ctx");
    assertThat(docs.source().namespace()).isEqualTo("team-a");
    assertThat(docs.source().kind()).isEqualTo("ConfigMap");
    assertThat(docs.source().name()).isEqualTo("cm-src");
    assertThat(docs.source().yaml())
        .contains("cm-src")
        .contains("a: \"1\"")
        .doesNotContain("a: \"9\"");
    assertThat(docs.target().yaml())
        .contains("cm-tgt")
        .contains("a: \"9\"")
        .doesNotContain("a: \"1\"");

    // Normalization: no API-server bookkeeping on either side.
    assertThat(docs.source().yaml())
        .doesNotContain("resourceVersion")
        .doesNotContain("uid")
        .doesNotContain("managedFields");
    assertThat(docs.target().yaml())
        .doesNotContain("resourceVersion")
        .doesNotContain("uid")
        .doesNotContain("managedFields");
  }

  /**
   * The annotation target is emitted as its own normalized YAML document —
   * the embedded JSON is parsed, not returned raw — and the live side has the
   * bookkeeping annotation stripped so it doesn't swamp the diff.
   */
  @Test
  void last_applied_target_honored() {
    String applied =
        "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"cm-app\","
            + "\"namespace\":\"team-a\"},\"data\":{\"a\":\"1\"}}";
    // live has drifted from the applied document: data.a is now "2"
    createConfigMap("cm-app", "team-a", Map.of("a", "2"), applied);

    DiffDocuments docs =
        diffService.diff(ref("configmaps", "team-a", "cm-app"), new DiffTarget.LastApplied());

    assertThat(docs.source().yaml()).contains("a: \"2\"");
    // the target is a normalized YAML doc — block style, not the JSON blob
    assertThat(docs.target().description())
        .contains("last-applied");
    assertThat(docs.target().yaml())
        .contains("a: \"1\"")
        .contains("kind: \"ConfigMap\"")
        .doesNotContain("{\"apiVersion\"");
    // the annotation itself is bookkeeping — stripped from both documents
    assertThat(docs.source().yaml()).doesNotContain("last-applied-configuration");
    assertThat(docs.target().yaml()).doesNotContain("last-applied-configuration");
  }

  /**
   * REQ-208.1 gate — a delta confined to flag-covered fields (labels,
   * annotations, {@code status}) collapses to two identical documents under
   * {@code ignoreMeta + ignoreStatus}; the same pair without flags still
   * shows the metadata delta. Exercised through the last-applied target so
   * the strip proves it runs identically on the parsed annotation document —
   * the embedded JSON below carries its own {@code status} block and
   * differing labels/annotations.
   */
  @Test
  void ignore_flags_meta_status_only_delta_yields_identical_last_applied_docs() {
    String applied =
        "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"cm-flag\","
            + "\"namespace\":\"team-a\",\"labels\":{\"track\":\"applied\"},"
            + "\"annotations\":{\"note\":\"applied\"}},\"data\":{\"a\":\"1\"},"
            + "\"status\":{\"observed\":true}}";
    createConfigMap(
        "cm-flag", "team-a", Map.of("a", "1"), applied,
        Map.of("track", "live"), Map.of("note", "live"));

    DiffDocuments flagged =
        diffService.diff(
            ref("configmaps", "team-a", "cm-flag"),
            new DiffTarget.LastApplied(),
            new DiffOptions(true, true));

    // meta/status-only delta + flags → empty diff (identical documents)
    assertThat(yamlTree(flagged.source().yaml()))
        .as(
            "flagged docs identical — source:%n%s%ntarget:%n%s",
            flagged.source().yaml(), flagged.target().yaml())
        .isEqualTo(yamlTree(flagged.target().yaml()));
    // status never reaches the emitted documents
    assertThat(flagged.source().yaml()).doesNotContain("status");
    assertThat(flagged.target().yaml()).doesNotContain("observed");

    DiffDocuments unflagged =
        diffService.diff(
            ref("configmaps", "team-a", "cm-flag"), new DiffTarget.LastApplied());

    // same pair without flags → the metadata delta is still shown
    assertThat(unflagged.source().yaml())
        .contains("track: \"live\"")
        .contains("note: \"live\"");
    assertThat(unflagged.target().yaml())
        .contains("track: \"applied\"")
        .contains("note: \"applied\"");
    assertThat(yamlTree(unflagged.source().yaml()))
        .isNotEqualTo(yamlTree(unflagged.target().yaml()));
  }

  /**
   * REQ-208.1 live-vs-live leg — under {@code ignoreMeta} both documents'
   * metadata reduce to {@code {name, namespace}}: a labels/annotations delta
   * between two live objects vanishes, leaving only the objects' names.
   * Under the default options the same delta remains visible.
   */
  @Test
  void ignore_meta_hides_metadata_delta_live_vs_live() {
    createConfigMap(
        "cm-im-src", "team-a", Map.of("a", "1"), null,
        Map.of("track", "src"), Map.of("note", "src"));
    createConfigMap(
        "cm-im-tgt", "team-a", Map.of("a", "1"), null,
        Map.of("track", "tgt"), Map.of("note", "tgt"));

    DiffDocuments docs =
        diffService.diff(
            ref("configmaps", "team-a", "cm-im-src"),
            new DiffTarget.Live(ref("configmaps", "team-a", "cm-im-tgt")),
            new DiffOptions(true, true));

    JsonNode srcMeta = yamlTree(docs.source().yaml()).get("metadata");
    assertThat(fieldNames(srcMeta)).containsExactlyInAnyOrder("name", "namespace");
    JsonNode tgtMeta = yamlTree(docs.target().yaml()).get("metadata");
    assertThat(fieldNames(tgtMeta)).containsExactlyInAnyOrder("name", "namespace");

    // with names neutralized the two documents are identical — an empty diff
    ObjectNode src = (ObjectNode) yamlTree(docs.source().yaml());
    ObjectNode tgt = (ObjectNode) yamlTree(docs.target().yaml());
    ((ObjectNode) src.get("metadata")).remove("name");
    ((ObjectNode) tgt.get("metadata")).remove("name");
    assertThat(src).isEqualTo(tgt);

    // without the flag the same label/annotation delta is still shown
    DiffDocuments defaultDocs =
        diffService.diff(
            ref("configmaps", "team-a", "cm-im-src"),
            new DiffTarget.Live(ref("configmaps", "team-a", "cm-im-tgt")));
    assertThat(defaultDocs.source().yaml()).contains("track: \"src\"");
    assertThat(defaultDocs.target().yaml()).contains("track: \"tgt\"");
  }

  /**
   * {@code ignoreMeta} narrows metadata only — it never swallows a real
   * {@code spec}/{@code data} delta.
   */
  @Test
  void ignore_meta_does_not_swallow_data_delta() {
    createConfigMap(
        "cm-dd-src", "team-a", Map.of("a", "1"), null,
        Map.of("track", "same"), Map.of());
    createConfigMap(
        "cm-dd-tgt", "team-a", Map.of("a", "2"), null,
        Map.of("track", "same"), Map.of());

    DiffDocuments docs =
        diffService.diff(
            ref("configmaps", "team-a", "cm-dd-src"),
            new DiffTarget.Live(ref("configmaps", "team-a", "cm-dd-tgt")),
            new DiffOptions(true, false));

    assertThat(docs.source().yaml()).contains("a: \"1\"").doesNotContain("a: \"2\"");
    assertThat(docs.target().yaml()).contains("a: \"2\"").doesNotContain("a: \"1\"");
  }

  @Test
  void missing_annotation_is_structured_404() {
    createConfigMap("cm-plain", "team-a", Map.of("a", "1"));

    assertThatThrownBy(
            () ->
                diffService.diff(
                    ref("configmaps", "team-a", "cm-plain"), new DiffTarget.LastApplied()))
        .isInstanceOf(DiffTargetNotFoundException.class)
        .hasMessageContaining("last-applied");
  }

  @Test
  void missing_live_target_is_structured_404() {
    createConfigMap("cm-here", "team-a", Map.of("a", "1"));

    assertThatThrownBy(
            () ->
                diffService.diff(
                    ref("configmaps", "team-a", "cm-here"),
                    new DiffTarget.Live(ref("configmaps", "team-a", "cm-gone"))))
        .isInstanceOf(DiffTargetNotFoundException.class)
        .hasMessageContaining("cm-gone");
  }

  @Test
  void missing_source_is_404() {
    assertThatThrownBy(
            () ->
                diffService.diff(
                    ref("configmaps", "team-a", "cm-missing"), new DiffTarget.LastApplied()))
        .isInstanceOf(ObjectNotFoundException.class)
        .hasMessageContaining("cm-missing");
  }

  @Test
  void unknown_context_is_404() {
    assertThatThrownBy(
            () ->
                diffService.diff(
                    new Ref("nope", "configmaps", "team-a", "cm"),
                    new DiffTarget.LastApplied()))
        .isInstanceOf(UnknownConnectionException.class);
  }

  @Test
  void unknown_kind_is_404() {
    assertThatThrownBy(
            () ->
                diffService.diff(
                    ref("frobnosticators", "team-a", "cm"), new DiffTarget.LastApplied()))
        .isInstanceOf(UnknownKindException.class);
  }
}
