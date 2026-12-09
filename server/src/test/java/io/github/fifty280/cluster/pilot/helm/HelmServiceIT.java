package io.github.fifty280.cluster.pilot.helm;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLFactory;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.helm.HelmService.ReleaseNotFoundException;
import io.github.fifty280.cluster.pilot.helm.dto.HelmRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * REQ-105.2 — {@link HelmService} reads releases through the Kubernetes
 * client only (the kubernetes-server-mock CRUD dispatcher); nothing here
 * resolves a helm binary. Malformed release secrets are skipped with a
 * warning rather than breaking the list.
 */
class HelmServiceIT {

  private static final Instant T1 = Instant.parse("2026-11-01T10:00:00Z");
  private static final Instant T2 = Instant.parse("2026-11-10T12:00:00Z");

  private KubernetesMockServer cluster;
  private ClusterConnectionManager manager;
  private HelmService service;
  private KubernetesClient admin;

  @BeforeEach
  void setUp() {
    cluster = startMockServer();
    manager =
        new ClusterConnectionManager(
            sourceOf(Map.of("ctx", cluster.url("/"))),
            () -> ConnectionOwnerResolver.LOCAL,
            Duration.ofMinutes(5),
            Duration.ofMillis(100),
            Duration.ofMillis(200));
    service = new HelmService(manager);
    admin = cluster.createClient();
    manager.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
  }

  @AfterEach
  void tearDown() {
    manager.destroy();
    admin.close();
    shutdownQuietly(cluster);
  }

  private void create(Secret secret) {
    admin.secrets().resource(secret).create();
  }

  @Test
  void list_returns_latest_revision_per_release_and_skips_malformed() {
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 1, "superseded", T1,
            "wordpress", "17.0.5", null, null, null));
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 2, "deployed", T2,
            "wordpress", "17.0.6", null, null, null));
    create(
        HelmFixtures.releaseSecret(
            "db", "mariadb", 1, "deployed", T1,
            "mariadb", "12.1.0", null, null, null));
    // Same type + label as a real release secret, but an undecodable payload.
    create(
        new SecretBuilder()
            .withNewMetadata()
            .withName("sh.helm.release.v1.broken.v1")
            .withNamespace("apps")
            .withLabels(Map.of("owner", "helm", "name", "broken", "version", "1"))
            .endMetadata()
            .withType("helm.sh/release.v1")
            .addToData(
                "release",
                Base64.getEncoder()
                    .encodeToString("garbage".getBytes(StandardCharsets.UTF_8)))
            .build());
    // An ordinary secret — not helm-owned — must not surface.
    create(
        new SecretBuilder()
            .withNewMetadata()
            .withName("app-config")
            .withNamespace("apps")
            .endMetadata()
            .withType("Opaque")
            .addToData("k", "dg==")
            .build());

    List<HelmRelease> releases = service.list("ctx");

    assertThat(releases).hasSize(2);
    assertThat(releases.stream().map(HelmRelease::name).toList())
        .containsExactlyInAnyOrder("wordpress", "mariadb");
    HelmRelease wordpress =
        releases.stream().filter(r -> "wordpress".equals(r.name())).findFirst().orElseThrow();
    assertThat(wordpress.namespace()).isEqualTo("apps");
    assertThat(wordpress.chart()).isEqualTo("wordpress");
    assertThat(wordpress.chartVersion()).isEqualTo("17.0.6");
    assertThat(wordpress.revision()).isEqualTo(2);
    assertThat(wordpress.status()).isEqualTo("deployed");
    assertThat(wordpress.updated()).isEqualTo("2026-11-10T12:00:00Z");

    List<HelmRelease> appsOnly = service.list("ctx", "apps");
    assertThat(appsOnly).hasSize(1);
    assertThat(appsOnly.get(0).name()).isEqualTo("wordpress");

    List<HelmRelease> none = service.list("ctx", "nonexistent");
    assertThat(none).isEmpty();
  }

  @Test
  void detail_returns_merged_values_manifest_and_history() {
    String chartDefaults =
        "image:\n  tag: 1.0\n  pullPolicy: Always\nservice:\n  port: 80\n";
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 1, "superseded", T1,
            "wordpress", "17.0.6",
            "image:\n  tag: 1.0\n", chartDefaults, "manifest-v1"));
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 2, "deployed", T2,
            "wordpress", "17.0.6",
            "image:\n  tag: 2.0\n", chartDefaults, "manifest-v2"));

    HelmReleaseDetail detail = service.detail("ctx", "apps", "wordpress");

    assertThat(detail.release().name()).isEqualTo("wordpress");
    assertThat(detail.release().revision()).isEqualTo(2);
    // Merged values = chart defaults with the user-supplied overrides applied.
    JsonNode values = readYaml(detail.values());
    assertThat(values.at("/image/tag").asString()).isEqualTo("2.0");
    assertThat(values.at("/image/pullPolicy").asString()).isEqualTo("Always");
    assertThat(values.at("/service/port").asInt()).isEqualTo(80);
    assertThat(detail.manifest()).isEqualTo("manifest-v2");
    assertThat(detail.history()).hasSize(2);
    assertThat(detail.history().stream().map(HelmReleaseDetail.HelmRevision::revision).toList())
        .containsExactly(1, 2);
    assertThat(detail.history().get(0).status()).isEqualTo("superseded");
    assertThat(detail.history().get(1).status()).isEqualTo("deployed");
    assertThat(detail.history().get(1).updated()).isEqualTo("2026-11-10T12:00:00Z");
  }

  @Test
  void detail_unknown_release_throws_not_found() {
    assertThatThrownBy(() -> service.detail("ctx", "apps", "ghost"))
        .isInstanceOf(ReleaseNotFoundException.class);
  }

  /**
   * {@code helm list} parity: an uninstalled release leaves secrets with
   * {@code status=deleted} behind; the list hides them while {@code detail}
   * still resolves the full history.
   */
  @Test
  void list_hides_uninstalled_releases_but_detail_still_shows_history() {
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 1, "deployed", T1,
            "wordpress", "17.0.6", null, null, null));
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 2, "deleted", T2,
            "wordpress", "17.0.6", null, null, null));
    create(
        HelmFixtures.releaseSecret(
            "db", "mariadb", 1, "deployed", T1,
            "mariadb", "12.1.0", null, null, null));

    List<HelmRelease> releases = service.list("ctx");

    assertThat(releases.stream().map(HelmRelease::name).toList())
        .containsExactly("mariadb");
    HelmReleaseDetail detail = service.detail("ctx", "apps", "wordpress");
    assertThat(detail.release().status()).isEqualTo("deleted");
    assertThat(detail.history()).hasSize(2);
  }

  /**
   * The compressed secret is bounded by the API server but its gzip expansion
   * is not — a planted bomb must inflate to the decoder's ceiling, degrade to
   * skip, and never threaten the list (or the JVM). The payload carries a
   * valid release prefix, so without the cap it would decode and list.
   */
  @Test
  void list_skips_secret_that_inflates_past_the_cap() {
    byte[] proto =
        HelmFixtures.releaseProto(
            "apps", "bomb", 1, "deployed", T1,
            "bomb-chart", "1.0.0", null, null, null);
    create(
        new SecretBuilder()
            .withNewMetadata()
            .withName("sh.helm.release.v1.bomb.v1")
            .withNamespace("apps")
            .withLabels(Map.of("owner", "helm", "name", "bomb", "version", "1"))
            .endMetadata()
            .withType("helm.sh/release.v1")
            .addToData(
                "release",
                Base64.getEncoder()
                    .encodeToString(
                        HelmFixtures.gzipWithZeroPadding(
                            proto, (int) ReleaseDecoder.MAX_INFLATED_BYTES)))
            .build());
    create(
        HelmFixtures.releaseSecret(
            "db", "mariadb", 1, "deployed", T1,
            "mariadb", "12.1.0", null, null, null));

    assertThat(service.list("ctx").stream().map(HelmRelease::name).toList())
        .containsExactly("mariadb");
  }

  /**
   * The detail read must not fetch+gunzip every release on the cluster: the
   * secret list is narrowed server-side to the release's namespace and its
   * helm-stamped {@code name} label.
   */
  @Test
  void detail_narrows_the_secret_fetch_to_the_release() throws Exception {
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 1, "deployed", T1,
            "wordpress", "17.0.6", null, null, null));
    create(
        HelmFixtures.releaseSecret(
            "db", "mariadb", 1, "deployed", T1,
            "mariadb", "12.1.0", null, null, null));

    assertThat(service.detail("ctx", "apps", "wordpress").release().name())
        .isEqualTo("wordpress");

    RecordedRequest fetch = cluster.getLastRequest();
    String path = URLDecoder.decode(fetch.getPath(), StandardCharsets.UTF_8);
    assertThat(path).startsWith("/api/v1/namespaces/apps/secrets");
    assertThat(path).contains("name=wordpress").contains("owner=helm");
  }

  /**
   * Helm stamps a {@code name} label on storage secrets, but a writer that
   * omits it must not hide the release: the detail read falls back to
   * scanning helm-owned secrets in the namespace and matches on the decoded
   * name.
   */
  @Test
  void detail_falls_back_when_secret_lacks_the_name_label() {
    create(
        new SecretBuilder(
                HelmFixtures.releaseSecret(
                    "apps", "wordpress", 1, "deployed", T1,
                    "wordpress", "17.0.6", null, null, null))
            .editMetadata()
            .withLabels(Map.of("owner", "helm")) // no name/version labels
            .endMetadata()
            .build());

    assertThat(service.detail("ctx", "apps", "wordpress").release().name())
        .isEqualTo("wordpress");
  }

  /**
   * Helm coalescing: an explicit {@code null} in user-supplied values
   * <em>deletes</em> the key from the merged result (the "disable a default
   * block" idiom) — it must not render as {@code key: null}.
   */
  @Test
  void detail_null_override_deletes_the_key() {
    String chartDefaults =
        "image:\n  tag: 1.0\nservice:\n  port: 80\n  type: ClusterIP\n";
    create(
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 1, "deployed", T1,
            "wordpress", "17.0.6",
            "service: null\n", chartDefaults, "manifest"));

    JsonNode values = readYaml(service.detail("ctx", "apps", "wordpress").values());

    assertThat(values.at("/image/tag").asString()).isEqualTo("1.0");
    assertThat(values.has("service")).isFalse();
  }

  @Test
  void unknown_context_throws_unknown_connection() {
    assertThatThrownBy(() -> service.list("ghost"))
        .isInstanceOf(UnknownConnectionException.class);
    assertThatThrownBy(() -> service.detail("ghost", "apps", "wordpress"))
        .isInstanceOf(UnknownConnectionException.class);
  }

  private static JsonNode readYaml(String doc) {
    try {
      return new ObjectMapper(new YAMLFactory()).readTree(doc);
    } catch (Exception e) {
      throw new AssertionError("detail.values() is not valid YAML: " + doc, e);
    }
  }
}
