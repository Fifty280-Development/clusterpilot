package io.github.fifty280.cluster.pilot.helm;

import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability.Source;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.function.LongSupplier;
import java.util.zip.GZIPInputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * REQ-106.1 — resolves a usable {@code helm} binary, preferring a managed,
 * version-pinned, checksum-verified copy under {@code ~/.clusterpilot/bin/} and
 * falling back to a {@code helm} found on {@code PATH}. When neither exists the
 * resolver reports unavailable (helm writes are then feature-disabled, never
 * an error).
 *
 * <p>Managed-binary lifecycle:
 *
 * <ol>
 *   <li>A cached binary is trusted only when its SHA-256 matches the checksum
 *       recorded in the {@code helm.sha256} sidecar written at install time.
 *       A missing or mismatching sidecar means the copy is untrusted — it is
 *       deleted and re-downloaded.
 *   <li>A download fetches {@code helm-v<VER>-<os>-<arch>.tar.gz} plus its
 *       published {@code .sha256sum} from the configured base URL
 *       ({@code https://get.helm.sh} by default), verifies the tarball against
 *       the published checksum <i>before</i> anything is written, extracts the
 *       {@code helm} entry, installs it executable, and records the extracted
 *       binary's SHA-256 in the sidecar for later cache validation.
 *   <li>Every download/verify failure is non-fatal — it logs and falls through
 *       to the PATH lookup.
 * </ol>
 *
 * <p>All network access goes through the {@link Downloader} seam so tests
 * never hit the network; platform and {@code PATH} are injectable for the same
 * reason.
 */
@Service
public class HelmBinaryResolver {

  private static final Logger log = LoggerFactory.getLogger(HelmBinaryResolver.class);

  /** Pinned helm release used for managed downloads. */
  static final String DEFAULT_VERSION = "3.16.3";

  /**
   * How long a {@link #resolve()} outcome is served from memory before
   * re-probing. Resolution costs real work — checksum-hashing the managed
   * binary, up to two HTTP fetches when it is absent, a {@code helm version}
   * subprocess probe on the PATH fallback — so per-request callers must hit
   * the memoized outcome, not redo it. The TTL bounds staleness (e.g. a helm
   * the user just installs) and {@link #invalidate()} forces a re-probe.
   */
  static final Duration MEMOIZE_TTL = Duration.ofSeconds(30);

  private static final String ARCHIVE_PATTERN = "helm-v%s-%s-%s.tar.gz";
  private static final String SIDECAR = "helm.sha256";

  private final String version;
  private final Path managedDir;
  private final String baseUrl;
  private final Downloader downloader;
  private final String pathEnv;
  private final String os;
  private final String arch;
  private final LongSupplier nanoTime;

  private HelmAvailability memoized;
  private long memoizedAtNanos;

  /** Fetches one URL's bytes — the only network seam in the resolver. */
  @FunctionalInterface
  public interface Downloader {
    byte[] download(String url) throws IOException;
  }

  @Autowired
  public HelmBinaryResolver(
      @Value("${clusterpilot.helm.version:" + DEFAULT_VERSION + "}") String version,
      @Value("${clusterpilot.helm.managed-dir:${user.home}/.clusterpilot/bin}") Path managedDir,
      @Value("${clusterpilot.helm.download-base-url:https://get.helm.sh}") String baseUrl) {
    this(
        version,
        managedDir,
        baseUrl,
        HelmBinaryResolver::httpDownload,
        System.getenv("PATH"),
        detectOs(),
        detectArch(),
        System::nanoTime);
  }

  /** Seam constructor — tests inject downloader, PATH, and platform. */
  HelmBinaryResolver(
      String version,
      Path managedDir,
      String baseUrl,
      Downloader downloader,
      String pathEnv,
      String os,
      String arch) {
    this(
        version,
        managedDir,
        baseUrl,
        downloader,
        pathEnv,
        os,
        arch,
        System::nanoTime);
  }

  /** Full seam constructor — tests additionally inject the TTL clock. */
  HelmBinaryResolver(
      String version,
      Path managedDir,
      String baseUrl,
      Downloader downloader,
      String pathEnv,
      String os,
      String arch,
      LongSupplier nanoTime) {
    this.version = version;
    this.managedDir = managedDir;
    this.baseUrl = baseUrl;
    this.downloader = downloader;
    this.pathEnv = pathEnv != null ? pathEnv : "";
    this.os = os;
    this.arch = arch;
    this.nanoTime = nanoTime;
  }

  /**
   * Resolves a usable helm binary, memoized for {@link #MEMOIZE_TTL}:
   * verified managed cache → managed download → PATH fallback → unavailable.
   * The outcome — including "unavailable" — is served from memory inside the
   * TTL so polls and feature-disabled submissions never repeat downloads,
   * checksum hashing, or version probes. Synchronized so concurrent callers
   * cannot double-download, race the sidecar check, or re-resolve in
   * parallel.
   */
  public synchronized HelmAvailability resolve() {
    long now = nanoTime.getAsLong();
    if (memoized != null && now - memoizedAtNanos < MEMOIZE_TTL.toNanos()) {
      return memoized;
    }
    HelmAvailability resolved = doResolve();
    memoized = resolved;
    // TTL counts from completion — a multi-minute download must not be
    // born stale.
    memoizedAtNanos = nanoTime.getAsLong();
    return resolved;
  }

  /** Drops the memoized outcome — the next {@link #resolve()} re-probes. */
  public synchronized void invalidate() {
    memoized = null;
  }

  /** The actual resolution walk; only ever called under the monitor. */
  private HelmAvailability doResolve() {
    Path managed = managedDir.resolve(exeName());
    if (Files.isRegularFile(managed)) {
      if (checksumMatches(managed)) {
        return new HelmAvailability(true, managed.toString(), Source.MANAGED, "v" + version);
      }
      log.warn("managed helm at {} failed checksum verification — treating as untrusted", managed);
      deleteQuietly(managed);
    }
    HelmAvailability downloaded = tryDownload(managed);
    if (downloaded != null) {
      return downloaded;
    }
    Path onPath = findOnPath();
    if (onPath != null) {
      return new HelmAvailability(true, onPath.toString(), Source.PATH, probeVersion(onPath));
    }
    log.info("no helm binary available — managed download failed/absent and none on PATH");
    return HelmAvailability.unavailable();
  }

  // ---- managed install -----------------------------------------------------

  /**
   * Downloads the pinned release tarball + published checksum, verifies the
   * tarball, extracts and installs the helm entry, and records the extracted
   * binary's checksum. Null on any failure — the caller falls back to PATH.
   */
  private HelmAvailability tryDownload(Path managed) {
    if (os == null) {
      // No published helm build exists for this platform — installing a
      // mismatched binary would report MANAGED for something that cannot
      // execute. Skip straight to the PATH fallback.
      log.info("unrecognized OS — no managed helm build available; trying PATH");
      return null;
    }
    try {
      String archive = ARCHIVE_PATTERN.formatted(version, os, arch);
      byte[] tarball = downloader.download(baseUrl + "/" + archive);
      String published = new String(downloader.download(baseUrl + "/" + archive + ".sha256sum"),
          StandardCharsets.UTF_8).trim();
      String expected = published.split("\\s+")[0];
      String actual = sha256Hex(tarball);
      if (!expected.equalsIgnoreCase(actual)) {
        log.warn("helm download checksum mismatch (expected {}, got {}) — refusing to install",
            expected, actual);
        return null;
      }
      byte[] binary = extractHelm(tarball);
      if (binary == null) {
        log.warn("downloaded helm archive {} contained no helm binary", archive);
        return null;
      }
      installManaged(managed, binary);
      return new HelmAvailability(true, managed.toString(), Source.MANAGED, "v" + version);
    } catch (IOException | RuntimeException e) {
      log.info("managed helm download unavailable: {}", e.toString());
      return null;
    }
  }

  /** Installs the extracted binary executable-only-by-owner plus its sidecar. */
  private void installManaged(Path managed, byte[] binary) throws IOException {
    Files.createDirectories(managedDir);
    Files.write(managed, binary);
    try {
      Files.setPosixFilePermissions(managed, PosixFilePermissions.fromString("rwx------"));
    } catch (UnsupportedOperationException e) {
      // Non-POSIX filesystem — make a best effort to mark it executable.
      if (!managed.toFile().setExecutable(true, true)) {
        log.warn("could not mark {} executable", managed);
      }
    }
    Files.writeString(managedDir.resolve(SIDECAR), sha256Hex(binary));
  }

  /** The cached binary is trusted iff its SHA-256 equals the sidecar's. */
  private boolean checksumMatches(Path managed) {
    try {
      Path sidecar = managedDir.resolve(SIDECAR);
      if (!Files.isRegularFile(sidecar)) {
        return false;
      }
      String expected = Files.readString(sidecar, StandardCharsets.UTF_8).trim();
      return expected.equalsIgnoreCase(sha256Hex(Files.readAllBytes(managed)));
    } catch (IOException | RuntimeException e) {
      return false;
    }
  }

  // ---- PATH fallback ---------------------------------------------------------

  /** First executable {@code helm} on the injected PATH, or null. */
  private Path findOnPath() {
    for (String dir : pathEnv.split(java.io.File.pathSeparator, -1)) {
      if (dir.isBlank()) {
        continue;
      }
      Path candidate;
      try {
        candidate = Path.of(dir).resolve(exeName());
      } catch (InvalidPathException e) {
        // A garbage PATH entry must not crash resolve() — skip it.
        log.debug("ignoring malformed PATH entry {}", dir, e);
        continue;
      }
      if (Files.isRegularFile(candidate) && Files.isExecutable(candidate)) {
        return candidate;
      }
    }
    return null;
  }

  /**
   * Best-effort {@code helm version --short} probe — a resolved-but-broken
   * PATH binary still counts as available (it is all we have); the version is
   * just absent. Five-second ceiling so a hung binary cannot stall resolve.
   */
  private static String probeVersion(Path helm) {
    try {
      List<String> cmd = new ArrayList<>();
      if ("windows".equals(detectOs()) && !helm.toString().toLowerCase(Locale.ROOT).endsWith(".exe")) {
        cmd.add("sh");
      }
      cmd.add(helm.toString());
      cmd.add("version");
      cmd.add("--short");
      Process process = new ProcessBuilder(cmd).start();
      if (!process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
        process.destroyForcibly();
        return null;
      }
      String out =
          new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
      if (process.exitValue() != 0 || out.isBlank()) {
        return null;
      }
      // "v3.14.2+g1a2b3c4" → "v3.14.2"
      String first = out.lines().findFirst().orElse("").trim();
      int plus = first.indexOf('+');
      return plus > 0 ? first.substring(0, plus) : first;
    } catch (IOException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      return null;
    }
  }

  // ---- platform / archive plumbing -------------------------------------------

  private String exeName() {
    return "windows".equals(os) ? "helm.exe" : "helm";
  }

  static String detectOs() {
    return detectOs(System.getProperty("os.name", ""));
  }

  /**
   * Maps an {@code os.name} value to the OS token used in helm release archive
   * names, or null when helm publishes no build for the platform — the
   * resolver then skips the managed download and relies on the PATH fallback
   * rather than installing a binary that cannot execute. "darwin" is checked
   * before "win" because it contains "win" as a substring.
   */
  static String detectOs(String osName) {
    String name = osName.toLowerCase(Locale.ROOT);
    if (name.contains("mac") || name.contains("darwin")) {
      return "darwin";
    }
    if (name.contains("win")) {
      return "windows";
    }
    if (name.contains("linux")) {
      return "linux";
    }
    return null;
  }

  static String detectArch() {
    String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
    return switch (arch) {
      case "aarch64", "arm64" -> "arm64";
      case "x86_64", "amd64" -> "amd64";
      default -> arch.startsWith("arm") ? "arm" : arch;
    };
  }

  /**
   * Minimal ustar reader: scans the (gzipped) tarball for the entry named
   * {@code helm}/{@code helm.exe} — real helm archives nest it under
   * {@code <os>-<arch>/}. Returns its bytes, or null when absent/truncated.
   */
  private byte[] extractHelm(byte[] tarball) throws IOException {
    String wanted = exeName();
    try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(tarball))) {
      byte[] header;
      while ((header = in.readNBytes(512)).length == 512) {
        if (isZeroBlock(header)) {
          return null;
        }
        String name = tarString(header, 0, 100);
        long size = tarOctal(header, 124, 12);
        if (size < 0) {
          return null;
        }
        byte[] content = in.readNBytes((int) size);
        if (content.length < size) {
          return null; // truncated archive
        }
        long pad = (512 - (size % 512)) % 512;
        if (in.readNBytes((int) pad).length < pad) {
          return null;
        }
        if (name.equals(wanted) || name.endsWith("/" + wanted)) {
          return content;
        }
      }
      return null;
    }
  }

  private static boolean isZeroBlock(byte[] header) {
    for (byte b : header) {
      if (b != 0) {
        return false;
      }
    }
    return true;
  }

  private static String tarString(byte[] header, int offset, int width) {
    int end = offset;
    while (end < offset + width && header[end] != 0) {
      end++;
    }
    return new String(header, offset, end - offset, StandardCharsets.US_ASCII);
  }

  private static long tarOctal(byte[] header, int offset, int width) {
    String text = tarString(header, offset, width).trim();
    try {
      return Long.parseLong(text, 8);
    } catch (NumberFormatException e) {
      return -1;
    }
  }

  // ---- checksum + transport ------------------------------------------------

  private static String sha256Hex(byte[] bytes) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 unavailable", e);
    }
  }

  private static byte[] httpDownload(String url) throws IOException {
    try {
      HttpResponse<byte[]> response =
          HttpClient.newBuilder()
              .connectTimeout(Duration.ofSeconds(10))
              .followRedirects(HttpClient.Redirect.NORMAL)
              .build()
              .send(
                  HttpRequest.newBuilder(URI.create(url))
                      .timeout(Duration.ofMinutes(2))
                      .GET()
                      .build(),
                  HttpResponse.BodyHandlers.ofByteArray());
      if (response.statusCode() / 100 != 2) {
        throw new IOException("GET " + url + " -> HTTP " + response.statusCode());
      }
      return response.body();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("interrupted downloading " + url, e);
    }
  }

  private static void deleteQuietly(Path file) {
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      log.warn("could not remove untrusted helm binary {}", file, e);
    }
  }
}
