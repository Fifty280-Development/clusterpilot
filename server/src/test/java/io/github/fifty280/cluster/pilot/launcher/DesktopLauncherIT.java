package io.github.fifty280.cluster.pilot.launcher;

import static org.assertj.core.api.Assertions.assertThat;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REQ-403.2 — the packaged desktop entry point, verified the way jpackage
 * invokes it: a forked {@code java -cp … io.github.fifty280.cluster.pilot.launcher.DesktopLauncher}
 * process (never in-process — the launcher's whole contract is process
 * lifecycle). Assertions:
 *
 * <ul>
 *   <li>{@code GET /api/health} answers 200 within a bounded timeout;</li>
 *   <li>an explicit {@code --server.port} and the {@code PORT} env var are
 *       honored (the packaged app must let the OS/user pick the port);</li>
 *   <li>SIGTERM ({@link Process#destroy()}) exits the process — no leaked
 *       server still holding the port afterwards;</li>
 *   <li>headless environments degrade to logging the UI URL instead of
 *       crashing on {@code Desktop.browse}.</li>
 * </ul>
 *
 * <p>The child gets a scratch {@code user.home} (no ambient kubeconfig, no
 * writes to the real {@code ~/.clusterpilot}) and a scrubbed env so the forked
 * boot is deterministic.
 */
class DesktopLauncherIT {

  /** Spring Boot cold start on a warm CI box; poll interval keeps total ~ms. */
  private static final Duration HEALTH_TIMEOUT = Duration.ofSeconds(60);

  private static final Duration EXIT_TIMEOUT = Duration.ofSeconds(30);

  private static final Duration LOG_TIMEOUT = Duration.ofSeconds(15);

  /** The "Starting ClusterPilot desktop session" line advertises the bound port. */
  private static final Pattern SESSION_URL =
      Pattern.compile("Starting ClusterPilot desktop session on http://localhost:(\\d+)");

  @TempDir Path home;

  private Process process;
  private Path launcherLog;

  @AfterEach
  void killChild() throws InterruptedException {
    if (process != null) {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
      process.waitFor(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void servesHealthOnExplicitPortAndExitsOnSignal() throws Exception {
    int port = freePort();
    launch(Map.of(), "--server.port=" + port);

    assertThat(awaitHealth(port))
        .as("GET /api/health answers 200 on --server.port=%d within %s\n%s",
            port, HEALTH_TIMEOUT, launcherLog())
        .isTrue();

    process.destroy();
    assertThat(process.waitFor(EXIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
        .as("launcher process exits after SIGTERM\n%s", launcherLog())
        .isTrue();
    assertThat(healthStatus(port))
        .as("no leaked server still answering after shutdown")
        .isEqualTo(-1);
  }

  @Test
  void noArgInvocationBindsTheAdvertisedPort() throws Exception {
    // The actual jpackage invocation: the packaged app launches the entry
    // point with NO args — the launcher must pick a free loopback port and
    // append --server.port=<port> itself, so the advertised URL is the URL
    // the server actually answers on.
    launch(Map.of());

    int advertised = awaitAdvertisedPort();
    assertThat(advertised)
        .as("no-arg launcher logs the session URL (free-port fallback)\n%s",
            launcherLog())
        .isPositive();
    assertThat(awaitHealth(advertised))
        .as("GET /api/health answers 200 on the advertised port %d\n%s",
            advertised, launcherLog())
        .isTrue();
    assertThat(awaitLogContaining(
            "ClusterPilot UI available at http://localhost:" + advertised))
        .as("headless launcher degrades to logging the advertised URL\n%s",
            launcherLog())
        .isTrue();

    process.destroy();
    assertThat(process.waitFor(EXIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
        .as("launcher process exits after SIGTERM")
        .isTrue();
  }

  @Test
  void honorsPortEnvVar() throws Exception {
    int port = freePort();
    launch(Map.of("PORT", String.valueOf(port)));

    assertThat(awaitHealth(port))
        .as("GET /api/health answers 200 on PORT=%d env within %s\n%s",
            port, HEALTH_TIMEOUT, launcherLog())
        .isTrue();

    process.destroy();
    assertThat(process.waitFor(EXIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
        .as("launcher process exits after SIGTERM")
        .isTrue();
  }

  @Test
  void headlessRunLogsUiUrlInsteadOfCrashing() throws Exception {
    int port = freePort();
    launch(Map.of(), "--server.port=" + port);

    assertThat(awaitHealth(port))
        .as("server answers health before URL assertion\n%s", launcherLog())
        .isTrue();
    assertThat(awaitLogContaining(
            "ClusterPilot UI available at http://localhost:" + port))
        .as("headless launcher logs the UI URL via the degradation path "
            + "(not just the earlier 'Starting' line)\n%s", launcherLog())
        .isTrue();
    assertThat(process.isAlive())
        .as("headless launcher did not crash on Desktop.browse")
        .isTrue();
  }

  // --- forked-launcher harness -------------------------------------------------

  private void launch(Map<String, String> extraEnv, String... args) throws IOException {
    launcherLog = Files.createTempFile("desktop-launcher-", ".log");
    launcherLog.toFile().deleteOnExit();
    String javaBin =
        Path.of(System.getProperty("java.home"), "bin",
                isWindows() ? "java.exe" : "java")
            .toString();
    Path argFile = home.resolve("launcher.args");
    String cp = System.getProperty("java.class.path").replace('\\', '/');
    Files.writeString(argFile, "-cp\n\"" + cp + "\"\n");
    List<String> command = new ArrayList<>(List.of(
        javaBin,
        "-Djava.awt.headless=true",
        "-Duser.home=" + home.toAbsolutePath(),
        "@" + argFile.toAbsolutePath(),
        "io.github.fifty280.cluster.pilot.launcher.DesktopLauncher"));
    command.addAll(List.of(args));

    ProcessBuilder pb = new ProcessBuilder(command);
    // Deterministic local-mode boot: no ambient kubeconfig/profile/ports.
    for (String var : List.of("KUBECONFIG", "SPRING_PROFILES_ACTIVE", "PORT", "SERVER_PORT")) {
      pb.environment().remove(var);
    }
    pb.environment().putAll(extraEnv);
    pb.redirectErrorStream(true);
    pb.redirectOutput(launcherLog.toFile());
    process = pb.start();
  }

  private boolean awaitHealth(int port) throws InterruptedException {
    long deadline = System.nanoTime() + timeout(HEALTH_TIMEOUT).toNanos();
    while (System.nanoTime() < deadline) {
      if (process != null && !process.isAlive()) {
        return false; // launcher died — never going to answer
      }
      if (healthStatus(port) == 200) {
        return true;
      }
      Thread.sleep(250);
    }
    return false;
  }

  /** @return HTTP status, or -1 when nothing is listening / request fails. */
  private int healthStatus(int port) {
    try {
      HttpRequest request = HttpRequest.newBuilder()
          .uri(URI.create("http://localhost:" + port + "/api/health"))
          .GET()
          .timeout(Duration.ofSeconds(2))
          .build();
      return HttpClient.newHttpClient()
          .send(request, HttpResponse.BodyHandlers.discarding())
          .statusCode();
    } catch (IOException e) {
      return -1;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return -1;
    }
  }

  /**
   * Polls {@code launcher.log} for the advertised
   * {@code http://localhost:<port>} session URL.
   *
   * @return the advertised port, or -1 on timeout / dead process.
   */
  private int awaitAdvertisedPort() throws IOException, InterruptedException {
    long deadline = System.nanoTime() + timeout(LOG_TIMEOUT).toNanos();
    while (System.nanoTime() < deadline) {
      if (Files.exists(launcherLog)) {
        Matcher matcher = SESSION_URL.matcher(Files.readString(launcherLog));
        if (matcher.find()) {
          return Integer.parseInt(matcher.group(1));
        }
      }
      if (process != null && !process.isAlive()) {
        return -1; // launcher died before advertising
      }
      Thread.sleep(200);
    }
    return -1;
  }

  private boolean awaitLogContaining(String needle)
      throws IOException, InterruptedException {
    long deadline = System.nanoTime() + timeout(LOG_TIMEOUT).toNanos();
    while (System.nanoTime() < deadline) {
      if (Files.exists(launcherLog)
          && Files.readString(launcherLog).contains(needle)) {
        return true;
      }
      Thread.sleep(200);
    }
    return false;
  }

  private String launcherLog() {
    try {
      return launcherLog != null && Files.exists(launcherLog)
          ? "---- launcher.log ----\n" + Files.readString(launcherLog)
          : "(no launcher.log)";
    } catch (IOException e) {
      return "(unreadable launcher.log: " + e + ")";
    }
  }

  private static int freePort() {
    try (ServerSocket socket =
        new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException("no free loopback port", e);
    }
  }

  private static boolean isWindows() {
    return System.getProperty("os.name", "").toLowerCase().contains("win");
  }
}
