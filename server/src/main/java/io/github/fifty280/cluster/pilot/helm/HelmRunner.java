package io.github.fifty280.cluster.pilot.helm;

import io.github.fifty280.cluster.pilot.helm.dto.HelmRunResult;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * REQ-106.2 — executes {@code helm} operations as subprocesses against a
 * per-operation temporary kubeconfig.
 *
 * <p>Security contract:
 *
 * <ul>
 *   <li><b>argv array, never a shell.</b> {@link ProcessBuilder} is given the
 *       argv list verbatim; {@code argv.get(0)} is the resolved helm binary and
 *       the remaining elements are its arguments. No element is ever joined
 *       into or interpreted by a shell command line, so chart names, release
 *       names, and values containing shell metacharacters arrive literally.
 *   <li><b>Isolated kubeconfig.</b> The decoded kubeconfig material is written
 *       to a fresh owner-only (0600) temp file and passed to the child only via
 *       the {@code KUBECONFIG} environment variable — never as a {@code
 *       --kubeconfig} argv element (which could leak through process listings
 *       or helm's own error echoes). The file is deleted on every exit path:
 *       success, failure, timeout, spawn error, and cancellation.
 *   <li><b>Bounded execution.</b> {@link #run} waits at most {@code timeout}
 *       and then forcibly kills the entire spawned process tree — children
 *       and the root alike. An interrupt of the calling thread propagates the
 *       same kill and the interrupt flag is restored before returning. The
 *       post-kill reap is time-bounded so an unkillable process cannot hang
 *       the caller.
 *   <li><b>Verbatim stderr.</b> stderr is captured byte-for-byte; stdout is
 *       split into lines and pushed to {@code onLine} as it arrives.
 * </ul>
 */
@Component
public class HelmRunner {

  private static final Logger log = LoggerFactory.getLogger(HelmRunner.class);

  /** Default ceiling when callers pass no timeout — five minutes. */
  private static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(5);

  /** Grace period for the stream-drain threads after process death. */
  private static final long DRAIN_JOIN_MS = 5_000;

  /** Ceiling for reaping a forcibly-killed process before giving up. */
  private static final long REAP_WAIT_MS = 2_000;

  /**
   * Per-op stderr capture ceiling — verbatim up to the cap, then a
   * truncation marker. stderr is user-facing via the op handle, so an
   * unbounded buffer would let a pathological subprocess grow heap per op;
   * the drain keeps reading (discarding) past the cap so the child never
   * blocks on a full pipe.
   */
  static final int STDERR_CAP_BYTES = 1 << 20; // 1 MiB

  private static final String STDERR_TRUNCATED_MARKER =
      "\n[stderr truncated — exceeded the " + (STDERR_CAP_BYTES >> 20) + " MiB capture limit]";

  /**
   * Runs {@code argv} as a subprocess with {@code KUBECONFIG} pointing at a
   * temp file containing {@code kubeconfig}.
   *
   * @param argv executable + arguments, verbatim (no shell interpretation)
   * @param kubeconfig decoded kubeconfig bytes for this operation only
   * @param timeout maximum wall-clock time; null → five minutes
   * @param onLine stdout line consumer (may be null); invoked from a reader
   *     thread as lines arrive
   * @return the result — never null; {@code success} is false for non-zero
   *     exits, timeouts, cancellations, and spawn failures
   */
  public HelmRunResult run(
      List<String> argv, byte[] kubeconfig, Duration timeout, Consumer<String> onLine) {
    Objects.requireNonNull(argv, "argv");
    Objects.requireNonNull(kubeconfig, "kubeconfig");
    if (argv.isEmpty()) {
      return new HelmRunResult(-1, "empty argv", false, false);
    }
    Consumer<String> progress = onLine != null ? onLine : line -> {};
    Duration limit = timeout != null ? timeout : DEFAULT_TIMEOUT;

    Path kubeconfigFile = null;
    Process process = null;
    Thread stdoutDrain = null;
    Thread stderrDrain = null;
    StderrBuffer stderr = new StderrBuffer();
    try {
      kubeconfigFile = writeKubeconfig(kubeconfig);
      List<String> command;
      if (isWindows() && isShellScript(argv.get(0))) {
        command = new ArrayList<>();
        command.add("sh");
        command.addAll(argv);
      } else {
        command = argv;
      }
      ProcessBuilder builder = new ProcessBuilder(command);
      builder.environment().put("KUBECONFIG", kubeconfigFile.toAbsolutePath().toString());
      process = builder.start();

      Process running = process;
      stdoutDrain = Thread.ofVirtual().start(() -> drainStdout(running, progress));
      stderrDrain = Thread.ofVirtual().start(() -> drainStderr(running, stderr));

      if (!process.waitFor(limit.toMillis(), TimeUnit.MILLISECONDS)) {
        log.warn("helm operation timed out after {} — killing subprocess tree", limit);
        killTree(process);
        await(process);
        joinQuietly(stdoutDrain);
        joinQuietly(stderrDrain);
        // exitValue() throws for a still-running process — an unkillable
        // process may have survived the bounded reap.
        int code = process.isAlive() ? -1 : process.exitValue();
        return new HelmRunResult(code, stderr.string(), false, true);
      }
      joinQuietly(stdoutDrain);
      joinQuietly(stderrDrain);
      int exit = process.exitValue();
      return new HelmRunResult(exit, stderr.string(), exit == 0, false);
    } catch (InterruptedException cancelled) {
      killQuietly(process);
      joinQuietly(stdoutDrain);
      joinQuietly(stderrDrain);
      Thread.currentThread().interrupt(); // propagate cancellation to the caller
      return new HelmRunResult(-1, stderr.string(), false, false);
    } catch (IOException | UncheckedIOException e) {
      // Spawn failure (binary vanished, not executable) — surface as a failed
      // result with the error on the stderr channel.
      killQuietly(process);
      return new HelmRunResult(-1, stderr.string() + e, false, false);
    } finally {
      deleteQuietly(kubeconfigFile);
    }
  }

  // ---- subprocess plumbing -------------------------------------------------

  private static void drainStdout(Process process, Consumer<String> onLine) {
    try (BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        try {
          onLine.accept(line);
        } catch (RuntimeException consumerError) {
          log.warn("helm progress consumer threw; continuing", consumerError);
        }
      }
    } catch (IOException e) {
      log.debug("helm stdout stream closed", e);
    }
  }

  private static void drainStderr(Process process, StderrBuffer sink) {
    try (InputStream in = process.getErrorStream()) {
      byte[] chunk = new byte[8192];
      int n;
      while ((n = in.read(chunk)) != -1) {
        sink.write(chunk, n);
      }
    } catch (IOException e) {
      log.debug("helm stderr stream closed", e);
    }
  }

  /**
   * Forcibly kills the whole process tree — descendants first (so they cannot
   * reparent and escape), then the root. {@link Process#destroyForcibly()}
   * alone would orphan grandchildren that keep running past the timeout.
   */
  private static void killTree(Process process) {
    process.descendants().forEach(HelmRunner::destroyQuietly);
    process.destroyForcibly();
  }

  private static void destroyQuietly(ProcessHandle handle) {
    try {
      handle.destroyForcibly();
    } catch (RuntimeException e) {
      log.debug("could not kill descendant pid {}", handle.pid(), e);
    }
  }

  /**
   * Bounded reap after a forcible kill: waits up to {@link #REAP_WAIT_MS},
   * re-signals once, then waits once more. Without the bound an unkillable
   * child could hang {@code run()} forever.
   */
  private static void await(Process process) {
    try {
      if (!process.waitFor(REAP_WAIT_MS, TimeUnit.MILLISECONDS)) {
        process.destroyForcibly();
        if (!process.waitFor(REAP_WAIT_MS, TimeUnit.MILLISECONDS)) {
          log.warn(
              "helm subprocess pid {} still alive after forcible kill — abandoning",
              process.pid());
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void killQuietly(Process process) {
    if (process != null && process.isAlive()) {
      killTree(process);
      await(process);
    }
  }

  private static void joinQuietly(Thread thread) {
    if (thread == null) {
      return;
    }
    try {
      thread.join(DRAIN_JOIN_MS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // ---- kubeconfig temp file --------------------------------------------------

  /**
   * Writes the kubeconfig material to a fresh temp file restricted to the
   * owner. {@code Files.createTempFile} already uses owner-only permissions on
   * POSIX; the explicit attribute is belt-and-braces, with a plain fallback on
   * filesystems that do not support POSIX attributes.
   */
  private static Path writeKubeconfig(byte[] kubeconfig) throws IOException {
    return writeKubeconfig(kubeconfig, Files::write);
  }

  /** Seams the content-write step so tests can force a failure after create. */
  @FunctionalInterface
  interface KubeconfigFileWriter {
    void write(Path file, byte[] content) throws IOException;
  }

  /**
   * Creates the file, then delegates the content write to {@code writer}. If
   * the write throws, the half-written file — which may already contain
   * credential material — is deleted before the exception propagates:
   * {@code run()} only deletes the path this method returned, so a file that
   * never made it into the return value would be orphaned in the system temp
   * dir.
   */
  static Path writeKubeconfig(byte[] kubeconfig, KubeconfigFileWriter writer)
      throws IOException {
    Path file;
    try {
      FileAttribute<?>[] ownerOnly = {
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
      };
      file = Files.createTempFile("clusterpilot-helm-", ".kubeconfig", ownerOnly);
    } catch (UnsupportedOperationException | SecurityException e) {
      file = Files.createTempFile("clusterpilot-helm-", ".kubeconfig");
    }
    try {
      writer.write(file, kubeconfig);
    } catch (IOException | RuntimeException e) {
      deleteQuietly(file);
      throw e;
    }
    return file;
  }

  private static void deleteQuietly(Path file) {
    if (file == null) {
      return;
    }
    try {
      Files.deleteIfExists(file);
    } catch (IOException e) {
      log.warn("failed to delete temporary kubeconfig {}", file, e);
    }
  }

  /**
   * stderr capture bounded to {@link #STDERR_CAP_BYTES}: bytes beyond the
   * cap are discarded, never buffered, so verbatim output cannot grow heap
   * without limit. {@link #string()} appends a truncation marker when the
   * cap was hit so callers can tell the output was clipped.
   */
  private static final class StderrBuffer {
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private boolean truncated;

    synchronized void write(byte[] chunk, int length) {
      int room = STDERR_CAP_BYTES - out.size();
      if (room <= 0) {
        truncated = true;
        return;
      }
      int kept = Math.min(room, length);
      out.write(chunk, 0, kept);
      truncated |= kept < length;
    }

    synchronized String string() {
      String captured = out.toString(StandardCharsets.UTF_8);
      return truncated ? captured + STDERR_TRUNCATED_MARKER : captured;
    }
  }

  private static boolean isWindows() {
    return System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win");
  }

  private static boolean isShellScript(String path) {
    if (path.toLowerCase(java.util.Locale.ROOT).endsWith(".sh")) {
      return true;
    }
    try {
      Path p = Path.of(path);
      if (Files.isRegularFile(p)) {
        try (InputStream in = Files.newInputStream(p)) {
          byte[] magic = in.readNBytes(2);
          return magic.length == 2 && magic[0] == '#' && magic[1] == '!';
        }
      }
    } catch (Exception ignored) {
    }
    return false;
  }
}
