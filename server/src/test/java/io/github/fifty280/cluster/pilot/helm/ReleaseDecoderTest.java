package io.github.fifty280.cluster.pilot.helm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.fifty280.cluster.pilot.helm.ReleaseDecoder.DecodedRelease;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.SecretBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * REQ-105.1 — {@link ReleaseDecoder} turns a {@code helm.sh/release.v1} secret
 * (base64 → gzip → protobuf-lite) into a release record. Malformed input is
 * {@code Optional.empty()}, never an exception — the service must be able to
 * skip it without breaking the release list.
 */
class ReleaseDecoderTest {

  private static final Instant UPDATED = Instant.parse("2026-11-10T12:00:00Z");

  @Test
  void fixture_decodes_fields() {
    Secret secret =
        HelmFixtures.releaseSecret(
            "apps", "wordpress", 2, "deployed", UPDATED,
            "wordpress", "17.0.6",
            "image:\n  tag: latest\n",
            "service:\n  type: ClusterIP\n",
            "---\napiVersion: v1\nkind: Service\nmetadata:\n  name: wordpress\n");

    Optional<DecodedRelease> decoded = ReleaseDecoder.decode(secret);

    assertThat(decoded).isPresent();
    DecodedRelease r = decoded.orElseThrow();
    assertThat(r.name()).isEqualTo("wordpress");
    assertThat(r.namespace()).isEqualTo("apps");
    assertThat(r.chart()).isEqualTo("wordpress");
    assertThat(r.chartVersion()).isEqualTo("17.0.6");
    assertThat(r.revision()).isEqualTo(2);
    assertThat(r.status()).isEqualTo("deployed");
    assertThat(r.updated()).isEqualTo(UPDATED);
    assertThat(r.userValues()).isEqualTo("image:\n  tag: latest\n");
    assertThat(r.chartValues()).isEqualTo("service:\n  type: ClusterIP\n");
    assertThat(r.manifest()).contains("kind: Service");
  }

  @Test
  void wire_double_base64_form_decodes() {
    // The raw `data.release` value as it appears in serialized secret YAML is
    // base64(base64(gzip(proto))) — one wrap for helm, one for the k8s data map.
    Secret secret =
        new SecretBuilder()
            .withNewMetadata()
            .withName("sh.helm.release.v1.wordpress.v1")
            .withNamespace("apps")
            .endMetadata()
            .withType("helm.sh/release.v1")
            .addToData(
                "release",
                HelmFixtures.wireReleaseValue(
                    "apps", "wordpress", 1, "deployed", UPDATED,
                    "wordpress", "17.0.6", null, null, null))
            .build();

    Optional<DecodedRelease> decoded = ReleaseDecoder.decode(secret);

    assertThat(decoded).isPresent();
    assertThat(decoded.orElseThrow().name()).isEqualTo("wordpress");
    assertThat(decoded.orElseThrow().revision()).isEqualTo(1);
  }

  @Test
  void malformed_blob_is_empty_not_exception() {
    Secret secret =
        new SecretBuilder()
            .withNewMetadata()
            .withName("sh.helm.release.v1.broken.v1")
            .withNamespace("apps")
            .endMetadata()
            .withType("helm.sh/release.v1")
            .addToData(
                "release",
                Base64.getEncoder()
                    .encodeToString("not-a-release".getBytes(StandardCharsets.UTF_8)))
            .build();

    assertThat(ReleaseDecoder.decode(secret)).isEmpty();
  }

  @Test
  void garbage_that_survives_inflation_but_has_no_name_is_empty() {
    // Valid base64+gzip wrapping a proto message with no name field — helm
    // revisions always carry a name, so this cannot be a release record.
    byte[] nameless = HelmFixtures.releaseProto(
        "apps", null, 1, "deployed", UPDATED, "c", "1.0", null, null, null);
    Secret secret =
        new SecretBuilder()
            .withNewMetadata()
            .withName("sh.helm.release.v1.nameless.v1")
            .withNamespace("apps")
            .endMetadata()
            .withType("helm.sh/release.v1")
            .addToData("release", Base64.getEncoder().encodeToString(HelmFixtures.gzip(nameless)))
            .build();

    assertThat(ReleaseDecoder.decode(secret)).isEmpty();
  }

  @Test
  void missing_release_key_is_empty() {
    Secret secret =
        new SecretBuilder()
            .withNewMetadata()
            .withName("other-secret")
            .withNamespace("apps")
            .endMetadata()
            .withType("Opaque")
            .addToData(
                "other",
                Base64.getEncoder().encodeToString("x".getBytes(StandardCharsets.UTF_8)))
            .build();

    assertThat(ReleaseDecoder.decode(secret)).isEmpty();
  }

  @Test
  void null_secret_is_empty() {
    assertThat(ReleaseDecoder.decode(null)).isEmpty();
  }

  // ---- adversarial input -----------------------------------------------------

  /**
   * gzip expansion is unbounded relative to the compressed blob: a ~1.5 MB
   * secret can inflate to gigabytes and the resulting {@code OutOfMemoryError}
   * would escape {@code decode}'s {@code RuntimeException} catch. Inflation is
   * capped — anything past the ceiling is {@code Optional.empty()} (skip),
   * never an allocation attempt.
   *
   * <p>The payload carries a <em>valid release prefix</em>: without a cap it
   * would inflate fully and decode, so {@code isEmpty()} proves the ceiling —
   * not downstream parsing — rejected it.
   */
  @Test
  void payload_inflating_past_cap_is_empty_not_decoded() {
    byte[] proto =
        HelmFixtures.releaseProto(
            "apps", "wordpress", 1, "deployed", UPDATED,
            "wordpress", "17.0.6", null, null, null);
    // The zero tail alone is at the cap; head + field overhead push it over.
    Secret secret =
        releaseSecretWith(
            HelmFixtures.gzipWithZeroPadding(proto, (int) ReleaseDecoder.MAX_INFLATED_BYTES));

    assertThat(ReleaseDecoder.decode(secret)).isEmpty();
  }

  /** Same ceiling, pure-bomb shape: compressed zeros, no wire content at all. */
  @Test
  void pure_zero_inflation_bomb_is_empty() {
    Secret secret =
        releaseSecretWith(HelmFixtures.gzipZeros((int) ReleaseDecoder.MAX_INFLATED_BYTES + 1));

    assertThat(ReleaseDecoder.decode(secret)).isEmpty();
  }

  /**
   * The wire reader is hand-rolled over attacker-controllable input: every
   * prefix truncation must resolve without throwing, and cuts that land
   * inside a field must yield {@code Optional.empty()}.
   */
  @Test
  void truncated_wire_never_throws_and_mid_field_cuts_are_empty() {
    byte[] proto =
        HelmFixtures.releaseProto(
            "apps", "wordpress", 2, "deployed", UPDATED,
            "wordpress", "17.0.6", "image:\n  tag: latest\n", null, "manifest");

    for (int cut = 0; cut < proto.length; cut++) {
      Secret secret = releaseSecretWith(HelmFixtures.gzip(Arrays.copyOf(proto, cut)));
      assertThatCode(() -> ReleaseDecoder.decode(secret))
          .as("cut=%d of %d", cut, proto.length)
          .doesNotThrowAnyException();
    }
    // Representative cuts inside a field: empty buffer, mid-tag, mid-name,
    // mid-length-varint of the info field, and the last payload byte removed.
    for (int cut : new int[] {0, 1, 5, 12, proto.length - 1}) {
      assertThat(ReleaseDecoder.decode(releaseSecretWith(HelmFixtures.gzip(Arrays.copyOf(proto, cut)))))
          .as("cut=%d", cut)
          .isEmpty();
    }
    assertThat(ReleaseDecoder.decode(releaseSecretWith(HelmFixtures.gzip(proto)))).isPresent();
  }

  /**
   * Wire types 3/4 (proto start/end group) are unsupported — helm never emits
   * them; they must degrade to empty rather than a parse error escaping.
   */
  @Test
  void group_wire_types_are_rejected_as_empty() {
    byte[] proto =
        HelmFixtures.concat(
            HelmFixtures.str(1, "ghost"),
            HelmFixtures.tag(6, 3), // start-group on an unknown field
            HelmFixtures.str(2, "x"),
            HelmFixtures.tag(6, 4)); // end-group

    assertThat(ReleaseDecoder.decode(releaseSecretWith(HelmFixtures.gzip(proto)))).isEmpty();
  }

  @Test
  void helm3_json_envelope_decodes() {
    String json =
        """
        {
          "name": "argocd",
          "namespace": "argocd",
          "version": 1,
          "info": {
            "status": "deployed",
            "first_deployed": "2026-11-16T16:24:58.93039574Z",
            "last_deployed": "2026-11-16T16:24:58.93039574Z"
          },
          "chart": {
            "metadata": {
              "name": "argo-cd",
              "version": "10.3.2"
            },
            "values": {
              "server": { "replicas": 2 }
            }
          },
          "config": {
            "server": { "replicas": 3 }
          },
          "manifest": "---\\napiVersion: v1\\nkind: ConfigMap\\nmetadata:\\n  name: test\\n"
        }
        """;
    byte[] gzipped = HelmFixtures.gzip(json.getBytes(StandardCharsets.UTF_8));
    Secret secret = releaseSecretWith(gzipped);

    Optional<DecodedRelease> decoded = ReleaseDecoder.decode(secret);
    assertThat(decoded).isPresent();
    DecodedRelease r = decoded.orElseThrow();
    assertThat(r.name()).isEqualTo("argocd");
    assertThat(r.namespace()).isEqualTo("apps");
    assertThat(r.chart()).isEqualTo("argo-cd");
    assertThat(r.chartVersion()).isEqualTo("10.3.2");
    assertThat(r.revision()).isEqualTo(1);
    assertThat(r.status()).isEqualTo("deployed");
    assertThat(r.updated()).isEqualTo(Instant.parse("2026-11-16T16:24:58.93039574Z"));
    assertThat(r.userValues()).contains("replicas");
    assertThat(r.chartValues()).contains("replicas");
    assertThat(r.manifest()).contains("kind: ConfigMap");
  }

  private static Secret releaseSecretWith(byte[] gzipPayload) {
    return new SecretBuilder()
        .withNewMetadata()
        .withName("sh.helm.release.v1.adversarial.v1")
        .withNamespace("apps")
        .endMetadata()
        .withType("helm.sh/release.v1")
        .addToData("release", Base64.getEncoder().encodeToString(gzipPayload))
        .build();
  }
}
