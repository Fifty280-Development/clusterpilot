package io.github.fifty280.cluster.pilot.helm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.fifty280.cluster.pilot.helm.dto.HelmRunResult;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REQ-106.2 — {@link HelmRunner} executes helm as a subprocess with an argv
 * array (no shell), a per-operation temporary kubeconfig carried only by the
 * {@code KUBECONFIG} env var, an enforced timeout, cancellation propagation,
 * and verbatim stderr. The kubeconfig temp file is deleted on every exit
 * path.
 *
 * <p>All tests drive a stub {@code helm} shell script — no real binary, no
 * cluster. The stub records what it saw (argv, {@code $KUBECONFIG}, its own
 * pid) into {@link #dir} so the test can assert on the contract.
 */
class HelmRunnerTest {

  @TempDir Path dir;

  private final HelmRunner runner = new HelmRunner();

  // ---- argv + kubeconfig lifecycle ----------------------------------------

  @Test
  void stub_binary_receives_argv_and_kubeconfig_deleted() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s\\n' "$@" > "$OUT/argv.txt"
            printf '%s' "$KUBECONFIG" > "$OUT/kubeconfig-path.txt"
            cat "$KUBECONFIG" > "$OUT/kubeconfig-content.txt"
            echo "installing release"
            echo "done"
            """);
    byte[] kubeconfig = "apiVersion: v1\nclusters: []\n".getBytes(StandardCharsets.UTF_8);
    List<String> lines = new ArrayList<>();

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "upgrade", "wordpress", "bitnami/wordpress", "--namespace", "apps"),
            kubeconfig,
            Duration.ofSeconds(30),
            lines::add);

    assertThat(result.success()).isTrue();
    assertThat(result.exitCode()).isZero();
    assertThat(result.timedOut()).isFalse();
    assertThat(lines).containsExactly("installing release", "done");

    // argv arrived verbatim — one element per line, no shell joining.
    assertThat(Files.readAllLines(dir.resolve("argv.txt")))
        .containsExactly("upgrade", "wordpress", "bitnami/wordpress", "--namespace", "apps");

    // KUBECONFIG pointed at a real temp file holding exactly our bytes.
    Path kubeconfigPath = Path.of(Files.readString(dir.resolve("kubeconfig-path.txt")));
    assertThat(Files.readAllBytes(dir.resolve("kubeconfig-content.txt"))).isEqualTo(kubeconfig);

    // ...and the temp file is gone once run() returns.
    assertThat(kubeconfigPath).doesNotExist();
  }

  @Test
  void kubeconfig_temp_file_deleted_on_failure() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s' "$KUBECONFIG" > "$OUT/kubeconfig-path.txt"
            echo "boom" >&2
            exit 3
            """);

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "uninstall", "wordpress"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(30),
            line -> {});

    assertThat(result.success()).isFalse();
    assertThat(result.exitCode()).isEqualTo(3);
    assertThat(result.stderr()).isEqualTo("boom\n");
    Path kubeconfigPath = Path.of(Files.readString(dir.resolve("kubeconfig-path.txt")));
    assertThat(kubeconfigPath).doesNotExist();
  }

  @Test
  void kubeconfig_temp_file_is_owner_only() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        !isWindows(), "non-POSIX filesystem — 0600 check not applicable");
    // stat -c %a (GNU) / stat -f %Lp (BSD/macOS) — the file must be 0600
    // while the child is alive, not merely created-then-relaxed.
    Path stub =
        stub(
            """
            #!/bin/sh
            (stat -c %a "$KUBECONFIG" 2>/dev/null || stat -f %Lp "$KUBECONFIG") \\
              > "$OUT/kubeconfig-perms.txt"
            """);

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "version"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(30),
            line -> {});

    assertThat(result.success()).isTrue();
    assertThat(Files.readString(dir.resolve("kubeconfig-perms.txt")).trim()).isEqualTo("600");
  }

  @Test
  void kubeconfig_temp_file_deleted_when_write_throws() throws Exception {
    // If the write to the freshly-created temp file fails, the file must not
    // be orphaned in the system temp dir — the caller never learns its path.
    AtomicReference<Path> created = new AtomicReference<>();
    IOException diskFull = new IOException("simulated write failure");

    assertThatThrownBy(
            () ->
                HelmRunner.writeKubeconfig(
                    "kc".getBytes(StandardCharsets.UTF_8),
                    (file, content) -> {
                      created.set(file);
                      throw diskFull;
                    }))
        .isSameAs(diskFull);

    assertThat(created.get()).isNotNull();
    assertThat(created.get()).doesNotExist();
  }

  @Test
  void spawn_failure_returns_failed_result_with_error_on_stderr() throws Exception {
    Path missing = dir.resolve("definitely-not-helm");

    HelmRunResult result =
        runner.run(
            List.of(missing.toString(), "version"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(5),
            line -> {});

    assertThat(result.success()).isFalse();
    assertThat(result.exitCode()).isEqualTo(-1);
    assertThat(result.timedOut()).isFalse();
    assertThat(result.stderr()).contains("definitely-not-helm");
  }

  @Test
  void null_timeout_uses_default() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            echo "default timeout path"
            """);

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "version"),
            "kc".getBytes(StandardCharsets.UTF_8),
            null, // null → DEFAULT_TIMEOUT, must not NPE
            null); // null consumer is also legal

    assertThat(result.success()).isTrue();
    assertThat(result.exitCode()).isZero();
    assertThat(result.timedOut()).isFalse();
  }

  // ---- stderr / injection --------------------------------------------------

  @Test
  void stderr_returned_verbatim() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            printf 'Error: release %s\\n' 'wp "quoted" <x> & $HOME' >&2
            printf '  second line\\twith tab\\n' >&2
            exit 1
            """);

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "install", "wp", "chart"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(30),
            line -> {});

    assertThat(result.success()).isFalse();
    assertThat(result.stderr())
        .isEqualTo("Error: release wp \"quoted\" <x> & $HOME\n  second line\twith tab\n");
  }

  @Test
  void stderr_is_bounded_with_a_truncation_marker() throws Exception {
    // ~2 MiB of stderr — past the capture cap. The drain thread must keep
    // reading (discarding) so the child never blocks on a full pipe; the
    // result carries the cap's worth of bytes plus a truncation marker.
    Path stub =
        stub(
            """
            #!/bin/sh
            dd if=/dev/zero bs=1000000 count=2 2>/dev/null | tr '\\0' 'x' >&2
            exit 1
            """);

    HelmRunResult result =
        runner.run(
            List.of(stub.toString(), "install", "wp", "chart"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(30),
            line -> {});

    assertThat(result.success()).isFalse();
    assertThat(result.stderr()).contains("stderr truncated");
    assertThat(result.stderr().length())
        .isLessThan(HelmRunner.STDERR_CAP_BYTES + 200);
    assertThat(result.stderr()).startsWith("x");
  }

  @Test
  void argv_elements_are_never_shell_interpreted() throws Exception {
    Path pwned = dir.resolve("pwned");
    Path pwned2 = dir.resolve("pwned2");
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s\\n' "$@" > "$OUT/argv.txt"
            """);

    HelmRunResult result =
        runner.run(
            List.of(
                stub.toString(),
                "install",
                "release; touch " + pwned2,
                "$(touch " + pwned + ")"),
            "kc".getBytes(StandardCharsets.UTF_8),
            Duration.ofSeconds(30),
            line -> {});

    assertThat(result.success()).isTrue();
    assertThat(pwned).doesNotExist();
    assertThat(pwned2).doesNotExist();
    // The dangerous strings arrived as literal argv elements.
    assertThat(Files.readAllLines(dir.resolve("argv.txt")))
        .containsExactly("install", "release; touch " + pwned2, "$(touch " + pwned + ")");
  }

  // ---- timeout + cancellation ----------------------------------------------

  @Test
  void timeout_kills_process_and_cleans_up() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s' "$KUBECONFIG" > "$OUT/kubeconfig-path.txt"
            pid $$ > "$OUT/pid.txt"
            exec sleep 60
            """);

    // The timeout must outlive stub arming — a sub-second limit races
    // process spawn on a loaded machine and the kill can land before the
    // stub publishes its pid. Wait for the pid file first so a failure is
    // an arming problem, not a timing coin flip.
    AtomicReference<HelmRunResult> ref = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              try {
                ref.set(
                    runner.run(
                        List.of(stub.toString(), "upgrade", "wp", "chart"),
                        "kc".getBytes(StandardCharsets.UTF_8),
                        Duration.ofSeconds(10),
                        line -> {}));
              } catch (Throwable t) {
                error.set(t);
              }
            });
    worker.start();
    waitForFile(dir.resolve("pid.txt"));
    // 30s >> the 10s timeout but << the stub's 60s sleep: a live worker
    // here means the timeout never fired.
    worker.join(TimeUnit.SECONDS.toMillis(30));

    assertThat(worker.isAlive()).isFalse();
    assertThat(error.get()).isNull();
    HelmRunResult result = ref.get();
    assertThat(result).isNotNull();
    assertThat(result.success()).isFalse();
    assertThat(result.timedOut()).isTrue();

    // The subprocess is really dead — not just abandoned.
    long pid = Long.parseLong(Files.readString(dir.resolve("pid.txt")).trim());
    assertThat(ProcessHandle.of(pid)).isEmpty();

    Path kubeconfigPath = Path.of(Files.readString(dir.resolve("kubeconfig-path.txt")));
    assertThat(kubeconfigPath).doesNotExist();
  }

  @Test
  void timeout_kills_process_tree_not_just_root() throws Exception {
    org.junit.jupiter.api.Assumptions.assumeTrue(
        !isWindows(), "POSIX process tree fork not applicable on Windows");
    // Unlike `exec sleep`, this stub forks a real child — the timeout must
    // take down the whole tree, not orphan the grandchild.
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s' "$KUBECONFIG" > "$OUT/kubeconfig-path.txt"
            pid $$ > "$OUT/pid.txt"
            sleep 60 &
            pid $! > "$OUT/child-pid.txt"
            wait
            """);

    // Same arming race as the single-process timeout test, amplified —
    // child-pid.txt is the last file written, so it is the arming signal.
    AtomicReference<HelmRunResult> ref = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              try {
                ref.set(
                    runner.run(
                        List.of(stub.toString(), "upgrade", "wp", "chart"),
                        "kc".getBytes(StandardCharsets.UTF_8),
                        Duration.ofSeconds(10),
                        line -> {}));
              } catch (Throwable t) {
                error.set(t);
              }
            });
    worker.start();
    waitForFile(dir.resolve("child-pid.txt"));
    worker.join(TimeUnit.SECONDS.toMillis(30));

    assertThat(worker.isAlive()).isFalse();
    assertThat(error.get()).isNull();
    HelmRunResult result = ref.get();
    assertThat(result).isNotNull();
    assertThat(result.timedOut()).isTrue();
    assertThat(result.success()).isFalse();

    long rootPid = Long.parseLong(Files.readString(dir.resolve("pid.txt")).trim());
    long childPid = Long.parseLong(Files.readString(dir.resolve("child-pid.txt")).trim());
    assertThat(childPid).isNotEqualTo(rootPid);

    assertProcessGone(rootPid);
    assertProcessGone(childPid);

    Path kubeconfigPath = Path.of(Files.readString(dir.resolve("kubeconfig-path.txt")));
    assertThat(kubeconfigPath).doesNotExist();
  }

  @Test
  void interruption_kills_process_and_propagates() throws Exception {
    Path stub =
        stub(
            """
            #!/bin/sh
            printf '%s' "$KUBECONFIG" > "$OUT/kubeconfig-path.txt"
            pid $$ > "$OUT/pid.txt"
            exec sleep 60
            """);

    AtomicReference<HelmRunResult> ref = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    AtomicReference<Boolean> interruptFlagAfter = new AtomicReference<>();
    Thread worker =
        new Thread(
            () -> {
              try {
                ref.set(
                    runner.run(
                        List.of(stub.toString(), "upgrade", "wp", "chart"),
                        "kc".getBytes(StandardCharsets.UTF_8),
                        Duration.ofMinutes(5),
                        line -> {}));
                interruptFlagAfter.set(Thread.currentThread().isInterrupted());
              } catch (Throwable t) {
                error.set(t);
              }
            });
    worker.start();
    // Wait until the stub has started and published its pid.
    waitForFile(dir.resolve("pid.txt"));
    worker.interrupt();
    worker.join(TimeUnit.SECONDS.toMillis(15));

    assertThat(worker.isAlive()).isFalse();
    assertThat(error.get()).isNull();
    HelmRunResult result = ref.get();
    assertThat(result).isNotNull();
    assertThat(result.success()).isFalse();
    assertThat(result.timedOut()).isFalse();

    long pid = Long.parseLong(Files.readString(dir.resolve("pid.txt")).trim());
    assertThat(ProcessHandle.of(pid)).isEmpty();

    Path kubeconfigPath = Path.of(Files.readString(dir.resolve("kubeconfig-path.txt")));
    assertThat(kubeconfigPath).doesNotExist();
    // Cancellation propagated: run() restored the caller's interrupt flag.
    assertThat(interruptFlagAfter.get()).isTrue();
  }

  // ---- helpers ---------------------------------------------------------------

  private static boolean isWindows() {
    return System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win");
  }

  private static void setExecutable(Path path) throws IOException {
    try {
      Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwx------"));
    } catch (UnsupportedOperationException ignored) {
      path.toFile().setExecutable(true);
    }
  }

  /** Writes an executable stub script under {@link #dir}. */
  private Path stub(String body) throws IOException {
    Path script = dir.resolve("helm-stub-" + System.nanoTime() + ".sh");
    String rendered =
        "#!/bin/sh\n"
            + "pid() { [ -f /proc/$1/winpid ] && cat /proc/$1/winpid || echo \"$1\"; }\n"
            + "OUT=\"" + dir.toString().replace('\\', '/') + "\"\n"
            + stripShebang(body);
    Files.writeString(script, rendered);
    setExecutable(script);
    return script;
  }

  private static String stripShebang(String body) {
    return body.startsWith("#!") ? body.substring(body.indexOf('\n') + 1) : body;
  }

  private static void waitForFile(Path path) throws InterruptedException {
    for (int i = 0; i < 1500 && (!Files.exists(path) || fileSize(path) == 0); i++) {
      Thread.sleep(10);
    }
    if (!Files.exists(path) || fileSize(path) == 0) {
      throw new AssertionError("timed out waiting for " + path);
    }
  }

  private static long fileSize(Path path) {
    try {
      return Files.size(path);
    } catch (IOException e) {
      return 0;
    }
  }

  /**
   * Polls until the pid is truly gone — an orphaned descendant may take a
   * moment to be reaped by init after being killed.
   */
  private static void assertProcessGone(long pid) throws InterruptedException {
    for (int i = 0; i < 100 && ProcessHandle.of(pid).isPresent(); i++) {
      Thread.sleep(50);
    }
    assertThat(ProcessHandle.of(pid)).as("pid %s must be dead", pid).isEmpty();
  }
}
