package io.github.fifty280.cluster.pilot.helm;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.fifty280.cluster.pilot.helm.HelmBinaryResolver.Downloader;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability.Source;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REQ-106.1 — {@link HelmBinaryResolver} resolves a managed binary under a
 * managed dir (downloaded version-pinned, checksum-verified, cached), falls
 * back to {@code helm} on {@code PATH}, and reports unavailable when neither
 * exists. An unverified or checksum-mismatching binary is never trusted.
 *
 * <p>No test touches the network: downloads go through an injected
 * {@link Downloader} stub serving fabricated tarballs + checksums, and the
 * managed dir / {@code PATH} are temp directories.
 */
class HelmBinaryResolverTest {

  private static final String VERSION = "3.99.0";

  @TempDir Path managedDir;
  @TempDir Path pathDir;

  private final Downloader noNetwork =
      url -> {
        throw new IOException("no network in tests: " + url);
      };

  private HelmBinaryResolver resolver(Downloader downloader, String pathEnv) {
    return new HelmBinaryResolver(
        VERSION, managedDir, "https://example.test", downloader, pathEnv, "linux", "amd64");
  }

  // ---- managed binary -----------------------------------------------------

  @Test
  void managed_binary_with_valid_checksum_resolves() throws Exception {
    byte[] binary = "#!/bin/sh\necho managed\n".getBytes(StandardCharsets.UTF_8);
    installManaged(binary, sha256(binary));

    HelmAvailability availability = resolver(noNetwork, "").resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.MANAGED);
    assertThat(availability.path()).isEqualTo(managedDir.resolve("helm").toString());
    assertThat(availability.version()).isEqualTo("v" + VERSION);
  }

  @Test
  void managed_binary_with_checksum_mismatch_is_not_trusted() throws Exception {
    installManaged("tampered".getBytes(StandardCharsets.UTF_8), "0".repeat(64));
    // PATH fallback still applies once the managed copy is rejected.
    Path pathHelm = installOnPath();

    HelmAvailability availability = resolver(noNetwork, pathDir.toString()).resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
  }

  @Test
  void managed_binary_without_sidecar_checksum_is_not_trusted() throws Exception {
    Files.write(managedDir.resolve("helm"), "orphan".getBytes(StandardCharsets.UTF_8));
    Path pathHelm = installOnPath();

    HelmAvailability availability = resolver(noNetwork, pathDir.toString()).resolve();

    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
  }

  @Test
  void managed_absent_downloads_verifies_and_caches() throws Exception {
    byte[] binary = "#!/bin/sh\necho downloaded\n".getBytes(StandardCharsets.UTF_8);
    byte[] tarball = tarGz(Map.of("linux-amd64/helm", binary));
    Map<String, byte[]> served =
        Map.of(
            "https://example.test/helm-v" + VERSION + "-linux-amd64.tar.gz", tarball,
            "https://example.test/helm-v" + VERSION + "-linux-amd64.tar.gz.sha256sum",
                (sha256(tarball) + "  helm-v" + VERSION + "-linux-amd64.tar.gz\n")
                    .getBytes(StandardCharsets.UTF_8));
    Downloader stub = served::get;

    HelmAvailability availability = resolver(stub, "").resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.MANAGED);
    Path managed = managedDir.resolve("helm");
    assertThat(Files.readAllBytes(managed)).isEqualTo(binary);
    try {
      assertThat(Files.getPosixFilePermissions(managed))
          .contains(java.nio.file.attribute.PosixFilePermission.OWNER_EXECUTE);
    } catch (UnsupportedOperationException ignored) {
      assertThat(managed.toFile().canExecute()).isTrue();
    }
    // Sidecar records the extracted binary's checksum for later resolves.
    assertThat(Files.readString(managedDir.resolve("helm.sha256"))).isEqualTo(sha256(binary));

    // Second resolve serves from cache — downloader is never called.
    HelmAvailability again = resolver(noNetwork, "").resolve();
    assertThat(again.source()).isEqualTo(Source.MANAGED);
  }

  @Test
  void download_checksum_mismatch_falls_back_to_path() throws Exception {
    byte[] tarball = tarGz(Map.of("linux-amd64/helm", "bin".getBytes(StandardCharsets.UTF_8)));
    Map<String, byte[]> served =
        Map.of(
            "https://example.test/helm-v" + VERSION + "-linux-amd64.tar.gz", tarball,
            "https://example.test/helm-v" + VERSION + "-linux-amd64.tar.gz.sha256sum",
                "deadbeef".getBytes(StandardCharsets.UTF_8));
    Path pathHelm = installOnPath();

    HelmAvailability availability = resolver(served::get, pathDir.toString()).resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
    // The rejected artifact must not be left behind as a "managed" binary.
    assertThat(managedDir.resolve("helm")).doesNotExist();
  }

  // ---- PATH fallback / unavailable ------------------------------------------

  @Test
  void managed_absent_falls_back_to_path() throws Exception {
    Path pathHelm = installOnPath();

    HelmAvailability availability = resolver(noNetwork, pathDir.toString()).resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
    assertThat(availability.version()).isEqualTo("v3.14.2");
  }

  @Test
  void neither_managed_nor_path_reports_unavailable() {
    HelmAvailability availability = resolver(noNetwork, dir("empty-a") + java.io.File.pathSeparator + dir("empty-b")).resolve();

    assertThat(availability.available()).isFalse();
    assertThat(availability.source()).isNull();
    assertThat(availability.path()).isNull();
  }

  @Test
  void path_search_uses_path_separator_dirs() throws Exception {
    Path pathHelm = installOnPath();
    String pathEnv = dir("empty") + java.io.File.pathSeparator + pathDir + java.io.File.pathSeparator + dir("empty-2");

    HelmAvailability availability = resolver(noNetwork, pathEnv).resolve();

    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
  }

  @Test
  void malformed_path_entry_is_skipped_not_fatal() throws Exception {
    // A garbage PATH entry (NUL is invalid in a path on every filesystem)
    // must not blow up resolve() — it is skipped like a missing dir.
    Path pathHelm = installOnPath();
    String pathEnv = "garbage\0entry" + java.io.File.pathSeparator + pathDir + java.io.File.pathSeparator + "more\0garbage";

    HelmAvailability availability = resolver(noNetwork, pathEnv).resolve();

    assertThat(availability.available()).isTrue();
    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
  }

  @Test
  void only_malformed_path_entries_report_unavailable() {
    HelmAvailability availability = resolver(noNetwork, "bad\0one:also\0bad").resolve();

    assertThat(availability.available()).isFalse();
  }

  // ---- memoization ------------------------------------------------------------

  @Test
  void resolve_is_memoized_within_ttl() throws Exception {
    // The PATH fallback ends in a `helm version` subprocess probe — a PATH
    // stub that counts its invocations shows whether a second resolve()
    // re-probed or served the memoized outcome.
    Path marker = pathDir.resolve("probe-count.txt");
    installCountingProbe(marker);
    HelmBinaryResolver resolver = resolver(noNetwork, pathDir.toString());

    resolver.resolve();
    resolver.resolve();
    resolver.resolve();

    assertThat(Files.readAllLines(marker)).hasSize(1);
  }

  @Test
  void memoized_result_refreshes_after_ttl() throws Exception {
    Path marker = pathDir.resolve("probe-count.txt");
    installCountingProbe(marker);
    AtomicLong nanos = new AtomicLong();
    HelmBinaryResolver resolver =
        new HelmBinaryResolver(
            VERSION,
            managedDir,
            "https://example.test",
            noNetwork,
            pathDir.toString(),
            "linux",
            "amd64",
            nanos::get);

    resolver.resolve();
    resolver.resolve();
    assertThat(Files.readAllLines(marker)).hasSize(1);

    // Past the TTL the next resolve() re-probes.
    nanos.addAndGet(HelmBinaryResolver.MEMOIZE_TTL.toNanos() + 1);
    resolver.resolve();
    assertThat(Files.readAllLines(marker)).hasSize(2);
  }

  @Test
  void unavailable_outcome_is_memoized_without_repeating_download_attempts() {
    // With no managed binary and an empty PATH, every resolve() would
    // otherwise attempt an HTTP download — the exact per-request cost the
    // memoization exists to avoid.
    AtomicInteger attempts = new AtomicInteger();
    Downloader failing =
        url -> {
          attempts.incrementAndGet();
          throw new IOException("offline");
        };
    HelmBinaryResolver resolver = resolver(failing, "");

    assertThat(resolver.resolve().available()).isFalse();
    assertThat(resolver.resolve().available()).isFalse();
    assertThat(resolver.resolve().available()).isFalse();

    assertThat(attempts.get()).isEqualTo(1);
  }

  @Test
  void invalidate_forces_the_next_resolve_to_reprobe() throws Exception {
    Path marker = pathDir.resolve("probe-count.txt");
    installCountingProbe(marker);
    HelmBinaryResolver resolver = resolver(noNetwork, pathDir.toString());

    resolver.resolve();
    resolver.resolve();
    assertThat(Files.readAllLines(marker)).hasSize(1);

    resolver.invalidate();
    resolver.resolve();
    assertThat(Files.readAllLines(marker)).hasSize(2);
  }

  // ---- unknown platform -----------------------------------------------------

  @Test
  void unknown_os_skips_managed_download_and_uses_path() throws Exception {
    // No helm build exists for unrecognized OSes — downloading a linux binary
    // would install something that cannot run. The resolver must skip the
    // download entirely and fall back to PATH.
    Path pathHelm = installOnPath();
    AtomicInteger downloads = new AtomicInteger();
    Downloader counting =
        url -> {
          downloads.incrementAndGet();
          throw new IOException("download must not be attempted: " + url);
        };
    HelmBinaryResolver resolver =
        new HelmBinaryResolver(
            VERSION, managedDir, "https://example.test", counting,
            pathDir.toString(), null, "amd64");

    HelmAvailability availability = resolver.resolve();

    assertThat(availability.source()).isEqualTo(Source.PATH);
    assertThat(availability.path()).isEqualTo(pathHelm.toString());
    assertThat(downloads.get()).isZero();
  }

  @Test
  void detectOs_maps_known_platforms_and_rejects_unknown() {
    assertThat(HelmBinaryResolver.detectOs("Mac OS X")).isEqualTo("darwin");
    assertThat(HelmBinaryResolver.detectOs("Darwin")).isEqualTo("darwin");
    assertThat(HelmBinaryResolver.detectOs("Windows 11")).isEqualTo("windows");
    assertThat(HelmBinaryResolver.detectOs("Linux")).isEqualTo("linux");
    assertThat(HelmBinaryResolver.detectOs("FreeBSD")).isNull();
    assertThat(HelmBinaryResolver.detectOs("AIX")).isNull();
    assertThat(HelmBinaryResolver.detectOs("SunOS")).isNull();
    assertThat(HelmBinaryResolver.detectOs("")).isNull();
  }

  // ---- helpers ---------------------------------------------------------------

  /** Writes a managed {@code helm} plus its {@code helm.sha256} sidecar. */
  private void installManaged(byte[] binary, String checksumHex) throws IOException {
    Files.write(managedDir.resolve("helm"), binary);
    Files.writeString(managedDir.resolve("helm.sha256"), checksumHex);
  }

  private static void setExecutable(Path path) throws IOException {
    try {
      Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwxr-xr-x"));
    } catch (UnsupportedOperationException ignored) {
      path.toFile().setExecutable(true);
    }
  }

  /** Drops a fake {@code helm} script on the PATH dir; reports v3.14.2. */
  private Path installOnPath() throws IOException {
    Path helm = pathDir.resolve("helm");
    Files.writeString(helm, "#!/bin/sh\necho 'v3.14.2+g0000000'\n");
    setExecutable(helm);
    return helm;
  }

  /**
   * Drops a {@code helm} stub on the PATH dir that appends a line to
   * {@code markerFile} on every invocation — each line is one
   * {@code helm version} probe from {@link HelmBinaryResolver#resolve()}.
   */
  private Path installCountingProbe(Path markerFile) throws IOException {
    Path helm = pathDir.resolve("helm");
    Files.writeString(
        helm,
        "#!/bin/sh\nprintf 'probe\\n' >> \"" + markerFile + "\"\necho 'v3.14.2+g0000000'\n");
    setExecutable(helm);
    return helm;
  }

  private String dir(String name) {
    Path p = pathDir.resolveSibling(name);
    return p.toString();
  }

  private static String sha256(byte[] bytes) {
    try {
      return HexFormat.of()
          .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  /** Minimal ustar writer — enough to fabricate a helm release tarball. */
  private static byte[] tarGz(Map<String, byte[]> entries) throws IOException {
    ByteArrayOutputStream raw = new ByteArrayOutputStream();
    for (Map.Entry<String, byte[]> e : new LinkedHashMap<>(entries).entrySet()) {
      byte[] content = e.getValue();
      byte[] header = new byte[512];
      writeString(header, 0, e.getKey(), 100);
      writeString(header, 100, "0000755", 8); // mode
      writeString(header, 108, "0000000", 8); // uid
      writeString(header, 116, "0000000", 8); // gid
      writeString(header, 124, String.format("%011o", content.length), 12);
      writeString(header, 136, "00000000000", 12); // mtime
      for (int i = 148; i < 156; i++) {
        header[i] = ' ';
      }
      header[156] = '0'; // regular file
      writeString(header, 257, "ustar", 6);
      long sum = 0;
      for (byte b : header) {
        sum += b & 0xff;
      }
      writeString(header, 148, String.format("%06o", sum) + "\0 ", 8);
      raw.write(header);
      raw.write(content);
      int pad = (512 - (content.length % 512)) % 512;
      raw.write(new byte[pad]);
    }
    raw.write(new byte[1024]); // end-of-archive marker
    ByteArrayOutputStream gz = new ByteArrayOutputStream();
    try (GZIPOutputStream g = new GZIPOutputStream(gz)) {
      g.write(raw.toByteArray());
    }
    return gz.toByteArray();
  }

  private static void writeString(byte[] buf, int offset, String value, int width) {
    byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
    System.arraycopy(bytes, 0, buf, offset, Math.min(bytes.length, width));
  }
}
