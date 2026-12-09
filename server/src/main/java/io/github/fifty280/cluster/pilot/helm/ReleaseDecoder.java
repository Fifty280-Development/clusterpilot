package io.github.fifty280.cluster.pilot.helm;

import io.fabric8.kubernetes.api.model.Secret;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.zip.GZIPInputStream;
import tools.jackson.databind.JsonNode;

/**
 * REQ-105.1 — decodes a {@code helm.sh/release.v1} storage secret into a
 * release record without any protoc dependency or helm binary: the
 * {@code data.release} value is base64 (helm's Secrets driver) over gzip over
 * a serialized {@code hapi.release.Release} protobuf, which is walked here as
 * raw wire format.
 *
 * <p><b>Field numbers</b> — kept in this one block; they mirror helm's real
 * schema ({@code pkg/proto/hapi/release/release.proto},
 * {@code pkg/proto/hapi/chart/chart.proto}, shared by helm v2 and v3):
 *
 * <pre>
 * Release   name=1, info=2, chart=3, config=4, manifest=5, hooks=6,
 *           version=7, namespace=8
 * Info      status=1 (enum), first_deployed=2, last_deployed=3 (Timestamp)
 * Timestamp seconds=1, nanos=2
 * Chart     metadata=1, templates=2, values=3 (Config)
 * Metadata  name=1, version=4
 * Config    raw=1 (YAML blob)
 * </pre>
 *
 * The decomposition note speculated {@code manifest(9)}/{@code version(14)} —
 * those numbers do not exist in the real proto, but they are accepted as
 * fallbacks in case a variant encoding ever emits them.
 *
 * <p>Status enum ordinals (hapi.release.Status): unknown=0, deployed=1,
 * deleted=2, superseded=3, failed=4, deleting=5, pending_install=6,
 * pending_upgrade=7, pending_rollback=8, uninstalling=9.
 *
 * <p>Malformed input — bad base64, non-gzip payload, truncated wire data, or
 * a message with no release name — yields {@link Optional#empty()}; callers
 * skip the secret with a warning rather than failing the whole list.
 */
public final class ReleaseDecoder {

  /**
   * Ceiling on the inflated (gunzipped) release payload. The compressed blob
   * is bounded by the API server (~1.5 MB), but gzip expansion is not — a
   * planted {@code owner=helm} secret could otherwise inflate to gigabytes and
   * the {@code OutOfMemoryError} would escape {@link #decode}'s
   * {@code RuntimeException} catch. Real helm release protos are at most a
   * few MB; 64 MB is generous headroom.
   */
  static final long MAX_INFLATED_BYTES = 64L * 1024 * 1024;

  private ReleaseDecoder() {}

  /** One decoded release-storage secret (= one release revision). */
  public record DecodedRelease(
      String name,
      String namespace,
      String chart,
      String chartVersion,
      int revision,
      String status,
      Instant updated,
      String userValues,
      String chartValues,
      String manifest) {}

  /**
   * Decodes {@code secret}'s {@code data.release} blob. Empty on any decoding
   * failure — this method never throws for malformed input.
   */
  public static Optional<DecodedRelease> decode(Secret secret) {
    if (secret == null || secret.getData() == null) {
      return Optional.empty();
    }
    String encoded = secret.getData().get("release");
    if (encoded == null) {
      return Optional.empty();
    }
    try {
      byte[] payload = inflate(encoded);
      if (isJson(payload)) {
        return Optional.ofNullable(parseJson(payload, namespaceOf(secret)));
      }
      return Optional.ofNullable(parse(payload, namespaceOf(secret)));
    } catch (RuntimeException e) {
      return Optional.empty();
    }
  }

  private static boolean isJson(byte[] bytes) {
    if (bytes == null || bytes.length == 0) {
      return false;
    }
    for (byte b : bytes) {
      if (Character.isWhitespace(b)) {
        continue;
      }
      return b == '{';
    }
    return false;
  }

  private static DecodedRelease parseJson(byte[] jsonBytes, String secretNamespace) {
    try {
      JsonNode root = KubeJson.MAPPER.readTree(jsonBytes);
      if (root == null || !root.isObject()) {
        return null;
      }
      String name = root.path("name").asString(null);
      if (name == null || name.isBlank()) {
        return null;
      }
      String namespace = secretNamespace != null && !secretNamespace.isBlank()
          ? secretNamespace
          : root.path("namespace").asString(null);
      int revision = root.path("version").asInt(1);

      JsonNode info = root.path("info");
      String status = info.path("status").asString("unknown");
      String lastDeployedStr = info.path("last_deployed").asString(null);
      if (lastDeployedStr == null || lastDeployedStr.isBlank()) {
        lastDeployedStr = info.path("first_deployed").asString(null);
      }
      Instant updated = null;
      if (lastDeployedStr != null && !lastDeployedStr.isBlank()) {
        try {
          updated = Instant.parse(lastDeployedStr);
        } catch (RuntimeException ignored) {
        }
      }

      JsonNode chart = root.path("chart");
      JsonNode metadata = chart.path("metadata");
      String chartName = metadata.path("name").asString(null);
      String chartVersion = metadata.path("version").asString(null);

      JsonNode config = root.path("config");
      String userValues = null;
      if (!config.isMissingNode() && !config.isNull()) {
        userValues = config.isString() ? config.asString() : KubeJson.MAPPER.writeValueAsString(config);
      }

      JsonNode chartValuesNode = chart.path("values");
      String chartValues = null;
      if (!chartValuesNode.isMissingNode() && !chartValuesNode.isNull()) {
        chartValues = chartValuesNode.isString()
            ? chartValuesNode.asString()
            : KubeJson.MAPPER.writeValueAsString(chartValuesNode);
      }

      String manifest = root.path("manifest").asString(null);

      return new DecodedRelease(
          name,
          namespace,
          chartName,
          chartVersion,
          revision,
          status,
          updated,
          userValues,
          chartValues,
          manifest);
    } catch (Exception e) {
      return null;
    }
  }

  // ---- base64 / gzip envelope -------------------------------------------------

  /**
   * Undoes the storage envelope. Fabric8 hands us {@code data.release}
   * already base64-decoded once, i.e. helm's own base64(gzip(proto)) string —
   * one decode reaches the gzip stream. Callers passing the raw wire value
   * (serialized YAML) need one more decode; both are handled by retrying
   * until the gzip magic shows.
   */
  private static byte[] inflate(String encoded) {
    byte[] bytes = encoded.getBytes(StandardCharsets.UTF_8);
    for (int i = 0; i < 3 && !isGzip(bytes); i++) {
      bytes = Base64.getDecoder().decode(new String(bytes, StandardCharsets.UTF_8).trim());
    }
    if (!isGzip(bytes)) {
      throw new IllegalArgumentException("release payload is not gzip-compressed");
    }
    try (GZIPInputStream gz = new GZIPInputStream(new ByteArrayInputStream(bytes))) {
      // Inflate with a ceiling — never gz.readAllBytes(): the compressed blob
      // is bounded by the API server but its expansion is not, and an
      // OutOfMemoryError would escape decode()'s RuntimeException catch.
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] chunk = new byte[8192];
      long total = 0;
      int n;
      while ((n = gz.read(chunk)) != -1) {
        total += n;
        if (total > MAX_INFLATED_BYTES) {
          throw new IllegalArgumentException(
              "release payload inflates past " + MAX_INFLATED_BYTES + " bytes");
        }
        out.write(chunk, 0, n);
      }
      return out.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static boolean isGzip(byte[] bytes) {
    return bytes.length >= 2 && (bytes[0] & 0xff) == 0x1f && (bytes[1] & 0xff) == 0x8b;
  }

  // ---- protobuf-lite wire walk -------------------------------------------------

  private static DecodedRelease parse(byte[] proto, String secretNamespace) {
    String name = null;
    String manifest = null;
    String namespace = null;
    int revision = 0;
    byte[] info = null;
    byte[] chart = null;
    byte[] config = null;

    Reader r = new Reader(proto);
    while (r.hasNext()) {
      long tag = r.varint();
      int field = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      switch (field) {
        case 1 -> name = r.lenString(wire);
        case 2 -> info = r.lenBytes(wire);
        case 3 -> chart = r.lenBytes(wire);
        case 4 -> config = r.lenBytes(wire);
        case 5, 9 -> manifest = r.lenString(wire); // 5 canonical, 9 fallback
        case 7, 14 -> revision = r.intVarint(wire); // 7 canonical, 14 fallback
        case 8 -> namespace = r.lenString(wire);
        default -> r.skip(wire);
      }
    }
    if (name == null || name.isBlank()) {
      return null; // a helm revision always carries a name
    }

    Info i = parseInfo(info);
    Chart c = parseChart(chart);
    return new DecodedRelease(
        name,
        secretNamespace != null ? secretNamespace : namespace,
        c != null ? c.name() : null,
        c != null ? c.version() : null,
        revision,
        i != null ? statusName(i.status()) : "unknown",
        i != null ? i.lastDeployed() : null,
        rawConfig(config),
        c != null ? c.valuesRaw() : null,
        manifest);
  }

  private record Info(int status, Instant lastDeployed) {}

  private record Chart(String name, String version, String valuesRaw) {}

  private static Info parseInfo(byte[] info) {
    if (info == null) {
      return null;
    }
    int status = 0;
    Instant lastDeployed = null;
    Reader r = new Reader(info);
    while (r.hasNext()) {
      long tag = r.varint();
      int field = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      switch (field) {
        case 1 -> status = r.intVarint(wire);
        case 3 -> {
          byte[] ts = r.lenBytes(wire);
          if (ts != null) {
            lastDeployed = parseTimestamp(ts);
          }
        }
        default -> r.skip(wire);
      }
    }
    return new Info(status, lastDeployed);
  }

  /** google.protobuf.Timestamp — seconds=1 (varint), nanos=2 (varint). */
  private static Instant parseTimestamp(byte[] ts) {
    long seconds = 0;
    long nanos = 0;
    Reader r = new Reader(ts);
    while (r.hasNext()) {
      long tag = r.varint();
      int field = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      switch (field) {
        case 1 -> seconds = r.longVarint(wire);
        case 2 -> nanos = r.longVarint(wire);
        default -> r.skip(wire);
      }
    }
    return Instant.ofEpochSecond(seconds, nanos);
  }

  private static Chart parseChart(byte[] chart) {
    if (chart == null) {
      return null;
    }
    byte[] metadata = null;
    byte[] values = null;
    Reader r = new Reader(chart);
    while (r.hasNext()) {
      long tag = r.varint();
      int field = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      switch (field) {
        case 1 -> metadata = r.lenBytes(wire);
        case 3 -> values = r.lenBytes(wire);
        default -> r.skip(wire);
      }
    }
    String name = null;
    String version = null;
    if (metadata != null) {
      Reader rm = new Reader(metadata);
      while (rm.hasNext()) {
        long tag = rm.varint();
        int field = (int) (tag >>> 3);
        int wire = (int) (tag & 7);
        switch (field) {
          case 1 -> name = rm.lenString(wire);
          case 4 -> version = rm.lenString(wire);
          default -> rm.skip(wire);
        }
      }
    }
    return new Chart(name, version, rawConfig(values));
  }

  /** {@code hapi.chart.Config} — field 1 is the raw YAML blob. */
  private static String rawConfig(byte[] config) {
    if (config == null) {
      return null;
    }
    String raw = null;
    Reader r = new Reader(config);
    while (r.hasNext()) {
      long tag = r.varint();
      int field = (int) (tag >>> 3);
      int wire = (int) (tag & 7);
      if (field == 1) {
        raw = r.lenString(wire);
      } else {
        r.skip(wire);
      }
    }
    return raw;
  }

  private static String statusName(int code) {
    return switch (code) {
      case 1 -> "deployed";
      case 2 -> "deleted";
      case 3 -> "superseded";
      case 4 -> "failed";
      case 5 -> "deleting";
      case 6 -> "pending_install";
      case 7 -> "pending_upgrade";
      case 8 -> "pending_rollback";
      case 9 -> "uninstalling";
      default -> "unknown";
    };
  }

  private static String namespaceOf(Secret secret) {
    return secret.getMetadata() != null ? secret.getMetadata().getNamespace() : null;
  }

  /**
   * Minimal protobuf wire-format reader. Wire types: 0 varint, 1 fixed64,
   * 2 length-delimited, 5 fixed32 (groups 3/4 are rejected — helm never emits
   * them). Every read bounds-checks; overflow surfaces as
   * {@link IllegalArgumentException}, which {@link #decode} converts to empty.
   */
  private static final class Reader {
    private final byte[] buf;
    private int pos;

    Reader(byte[] buf) {
      this.buf = buf;
    }

    boolean hasNext() {
      return pos < buf.length;
    }

    long varint() {
      long result = 0;
      for (int shift = 0; shift < 70; shift += 7) {
        if (pos >= buf.length) {
          throw new IllegalArgumentException("truncated varint");
        }
        int b = buf[pos++] & 0xff;
        result |= (long) (b & 0x7f) << shift;
        if ((b & 0x80) == 0) {
          return result;
        }
      }
      throw new IllegalArgumentException("varint too long");
    }

    /** Reads a length-delimited field, or skips it when the wire type differs. */
    byte[] lenBytes(int wire) {
      if (wire != 2) {
        skip(wire);
        return null;
      }
      long n = varint();
      if (n < 0 || n > buf.length - pos) {
        throw new IllegalArgumentException("length-delimited field overruns buffer");
      }
      byte[] out = new byte[(int) n];
      System.arraycopy(buf, pos, out, 0, (int) n);
      pos += (int) n;
      return out;
    }

    String lenString(int wire) {
      byte[] bytes = lenBytes(wire);
      return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    int intVarint(int wire) {
      return (int) longVarint(wire);
    }

    long longVarint(int wire) {
      if (wire != 0) {
        skip(wire);
        return 0;
      }
      return varint();
    }

    void skip(int wire) {
      switch (wire) {
        case 0 -> varint();
        case 1 -> advance(8);
        case 2 -> lenBytes(2);
        case 5 -> advance(4);
        default -> throw new IllegalArgumentException("unsupported wire type " + wire);
      }
    }

    private void advance(int n) {
      if (n > buf.length - pos) {
        throw new IllegalArgumentException("fixed-width field overruns buffer");
      }
      pos += n;
    }
  }
}
