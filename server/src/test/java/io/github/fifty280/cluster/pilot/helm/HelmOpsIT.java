package io.github.fifty280.cluster.pilot.helm;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.helm.dto.HelmAvailability;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-106.3/REQ-106.4 — helm lifecycle write endpoints +
 * {@code POST install|upgrade|rollback|uninstall} under
 * {@code /api/clusters/{ctx}/helm} each return an operation handle whose
 * progress (stdout lines) and verbatim stderr are polled via
 * {@code GET .../helm/ops/{id}}; {@code GET .../helm/availability} reports the
 * resolved binary. Unavailable helm disables writes with a structured
 * {@code helm_unavailable} response — never an opaque error.
 *
 * <p>All ops drive a stub {@code helm} shell script through a stubbed
 * {@link HelmBinaryResolver} — no real binary, no cluster writes. The stub
 * records argv and {@code $KUBECONFIG} into {@link #dir} so the test asserts
 * the subprocess contract.
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "clusterpilot.helm.max-in-flight-ops=2")
@ActiveProfiles("local")
@SuppressWarnings("unchecked") // Map bodies → typed reads
class HelmOpsIT {

  private static final List<String> CONTEXTS = List.of("ctx", "ro", "other");
  private static final AtomicReference<HelmAvailability> AVAILABILITY =
      new AtomicReference<>(HelmAvailability.unavailable());
  private static final AtomicReference<String> OWNER =
      new AtomicReference<>(ConnectionOwnerResolver.LOCAL);

  private static KubernetesMockServer server;

  @TempDir Path dir;

  @BeforeAll
  static void startCluster() {
    server = startMockServer();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(server);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return CONTEXTS.stream()
              .map(c -> new ContextInfo(c, server.url("/"), c.equals("ctx")))
              .toList();
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return CONTEXTS.contains(contextName)
              ? Optional.of(
                  kubeconfigYaml(contextName, server.url("/"))
                      .getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }

    /** Mutable principal — lets the scoping leg switch users mid-test. */
    @Bean
    @Primary
    ConnectionOwnerResolver mutableOwnerResolver() {
      return OWNER::get;
    }

    /** Resolver that reports whatever {@link #AVAILABILITY} holds. */
    @Bean
    @Primary
    HelmBinaryResolver stubHelmResolver() {
      return new HelmBinaryResolver("0.0.0", Path.of("/clusterpilot-helm-it-no-such-dir"), "http://127.0.0.1:1") {
        @Override
        public synchronized HelmAvailability resolve() {
          return AVAILABILITY.get();
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;

  @BeforeEach
  void resetStubs() {
    OWNER.set(ConnectionOwnerResolver.LOCAL);
    AVAILABILITY.set(HelmAvailability.unavailable());
  }

  @AfterEach
  void cleanup() {
    OWNER.set(ConnectionOwnerResolver.LOCAL);
    AVAILABILITY.set(HelmAvailability.unavailable());
    try {
      connections.disconnect("ro");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // not connected
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<Map<String, Object>> post(String ctx, String op, Map<String, Object> body) {
    return restTemplate.exchange(
        url("/api/clusters/" + ctx + "/helm/" + op),
        HttpMethod.POST,
        new HttpEntity<>(body),
        new ParameterizedTypeReference<>() {});
  }

  private ResponseEntity<Map<String, Object>> getOp(String ctx, String opId) {
    return restTemplate.exchange(
        url("/api/clusters/" + ctx + "/helm/ops/" + opId),
        HttpMethod.GET,
        null,
        new ParameterizedTypeReference<>() {});
  }

  /** Polls the op until it leaves {@code running}; returns the final body. */
  private Map<String, Object> awaitTerminal(String ctx, String opId) {
    AtomicReference<Map<String, Object>> body = new AtomicReference<>();
    await(
        "helm op " + opId + " to reach a terminal state",
        Duration.ofSeconds(15),
        () -> {
          ResponseEntity<Map<String, Object>> r = getOp(ctx, opId);
          if (r.getStatusCode() != HttpStatus.OK || r.getBody() == null) {
            return false;
          }
          body.set(r.getBody());
          return !"running".equals(r.getBody().get("state"));
        });
    return body.get();
  }

  // ---- stub binaries --------------------------------------------------------

  private Path stubHelm(String body) throws IOException {
    Path script = dir.resolve("helm-stub-" + System.nanoTime() + ".sh");
    Files.writeString(
        script,
        "#!/bin/sh\nOUT=\""
            + dir.toString().replace('\\', '/')
            + "\"\n"
            + stripShebang(body));
    setExecutable(script);
    return script;
  }

  private static void setExecutable(Path path) throws IOException {
    try {
      Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwx------"));
    } catch (UnsupportedOperationException ignored) {
      path.toFile().setExecutable(true);
    }
  }

  private static String stripShebang(String body) {
    return body.startsWith("#!") ? body.substring(body.indexOf('\n') + 1) : body;
  }

  private void available(Path helm) {
    AVAILABILITY.set(
        new HelmAvailability(true, helm.toString(), HelmAvailability.Source.PATH, "v9.9.9"));
  }

  /**
   * Stub that records argv + {@code $KUBECONFIG} (+ any {@code --values} file)
   * per op name and echoes progress lines on stdout.
   */
  private static final String RECORDING_STUB =
      """
      printf '%s\\n' "$@" > "$OUT/$1-argv.txt"
      printf '%s' "$KUBECONFIG" > "$OUT/$1-kubeconfig-path.txt"
      cat "$KUBECONFIG" > "$OUT/$1-kubeconfig-content.txt"
      prev=""
      for a in "$@"; do
        if [ "$prev" = "--values" ]; then
          cat "$a" > "$OUT/$1-values-content.txt"
          printf '%s' "$a" > "$OUT/$1-values-path.txt"
        fi
        prev="$a"
      done
      echo "$1: pulling chart"
      echo "$1: applying manifests"
      echo "$1: done"
      """;

  // ------------------------------------------------------------- REQ-106.3

  @Test
  void install_returns_handle_then_progress_and_success() throws Exception {
    available(stubHelm(RECORDING_STUB));

    ResponseEntity<Map<String, Object>> created =
        post(
            "ctx",
            "install",
            Map.of(
                "name", "wp",
                "namespace", "apps",
                "chart", "bitnami/wordpress",
                "values", "replicas: 2\nimage:\n  tag: 6.1\n"));

    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    String opId = (String) created.getBody().get("opId");
    assertThat(opId).isNotBlank();

    Map<String, Object> status = awaitTerminal("ctx", opId);
    assertThat(status)
        .containsEntry("id", opId)
        .containsEntry("op", "install")
        .containsEntry("context", "ctx")
        .containsEntry("state", "succeeded")
        .containsEntry("exitCode", 0)
        .containsEntry("timedOut", false);
    assertThat((List<String>) status.get("progress"))
        .contains("install: pulling chart", "install: applying manifests", "install: done");

    // argv arrived verbatim — executable is argv[0] (the resolved binary).
    assertThat(Files.readAllLines(dir.resolve("install-argv.txt")))
        .startsWith("install", "wp", "bitnami/wordpress", "--namespace", "apps")
        .contains("--values");

    // The subprocess saw the caller's kubeconfig material via $KUBECONFIG —
    // and the temp file is gone after the run.
    assertThat(Files.readAllBytes(dir.resolve("install-kubeconfig-content.txt")))
        .isEqualTo(
            kubeconfigYaml("ctx", server.url("/")).getBytes(StandardCharsets.UTF_8));
    assertThat(Path.of(Files.readString(dir.resolve("install-kubeconfig-path.txt"))))
        .doesNotExist();

    // --values pointed at a temp file holding the submitted YAML verbatim —
    // deleted once the operation finished.
    assertThat(Files.readString(dir.resolve("install-values-content.txt")))
        .isEqualTo("replicas: 2\nimage:\n  tag: 6.1\n");
    assertThat(Path.of(Files.readString(dir.resolve("install-values-path.txt"))))
        .doesNotExist();
  }

  @Test
  void upgrade_rollback_uninstall_invoke_runner_with_expected_argv() throws Exception {
    available(stubHelm(RECORDING_STUB));

    String upgrade =
        (String)
            post(
                    "ctx",
                    "upgrade",
                    Map.of("name", "wp", "namespace", "apps", "chart", "bitnami/wordpress"))
                .getBody()
                .get("opId");
    assertThat(awaitTerminal("ctx", upgrade)).containsEntry("state", "succeeded");
    assertThat(Files.readAllLines(dir.resolve("upgrade-argv.txt")))
        .containsExactly("upgrade", "wp", "bitnami/wordpress", "--namespace", "apps");

    String rollback =
        (String)
            post("ctx", "rollback", Map.of("name", "wp", "namespace", "apps", "revision", 3))
                .getBody()
                .get("opId");
    assertThat(awaitTerminal("ctx", rollback)).containsEntry("state", "succeeded");
    assertThat(Files.readAllLines(dir.resolve("rollback-argv.txt")))
        .containsExactly("rollback", "wp", "3", "--namespace", "apps");

    String uninstall =
        (String)
            post("ctx", "uninstall", Map.of("name", "wp", "namespace", "apps"))
                .getBody()
                .get("opId");
    assertThat(awaitTerminal("ctx", uninstall)).containsEntry("state", "succeeded");
    assertThat(Files.readAllLines(dir.resolve("uninstall-argv.txt")))
        .containsExactly("uninstall", "wp", "--namespace", "apps");
  }

  @Test
  void helm_unavailable_disables_writes_without_erroring() throws Exception {
    AVAILABILITY.set(HelmAvailability.unavailable());

    for (String op : List.of("install", "upgrade", "rollback", "uninstall")) {
      ResponseEntity<Map<String, Object>> response =
          post("ctx", op, Map.of("name", "wp", "namespace", "apps", "chart", "c", "revision", 1));
      assertThat(response.getStatusCode()).as("%s unavailable", op).isEqualTo(HttpStatus.CONFLICT);
      assertThat(response.getBody()).containsEntry("error", "helm_unavailable");
    }
  }

  @Test
  void availability_endpoint_reports_resolver_state() throws Exception {
    Path stub = stubHelm("echo noop\n");
    available(stub);

    ResponseEntity<Map<String, Object>> on =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/availability"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(on.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(on.getBody())
        .containsEntry("available", true)
        .containsEntry("source", "path")
        .containsEntry("version", "v9.9.9");
    // The server's absolute binary path is not disclosed to callers.
    assertThat(on.getBody()).doesNotContainKey("path");

    AVAILABILITY.set(HelmAvailability.unavailable());
    ResponseEntity<Map<String, Object>> off =
        restTemplate.exchange(
            url("/api/clusters/ctx/helm/availability"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(off.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(off.getBody()).containsEntry("available", false);
  }

  @Test
  void saturated_queue_rejects_with_structured_429_then_drains() throws Exception {
    // clusterpilot.helm.max-in-flight-ops=2 for this context — two sleeping ops
    // fill the budget and the third submission is rejected, not queued.
    available(stubHelm("sleep 3\n"));
    Map<String, Object> body = Map.of("name", "wp", "namespace", "apps", "chart", "c");

    assertThat(post("ctx", "install", body).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(post("ctx", "install", body).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

    ResponseEntity<Map<String, Object>> rejected = post("ctx", "install", body);
    assertThat(rejected.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
    assertThat(rejected.getBody()).containsEntry("error", "helm_ops_saturated");

    // Once an in-flight op finishes the budget frees and a retry is admitted.
    AtomicReference<Map<String, Object>> retried = new AtomicReference<>();
    await(
        "a helm slot to free up",
        Duration.ofSeconds(15),
        () -> {
          ResponseEntity<Map<String, Object>> retry = post("ctx", "install", body);
          if (retry.getStatusCode() != HttpStatus.ACCEPTED || retry.getBody() == null) {
            return false;
          }
          retried.set(retry.getBody());
          return true;
        });
    String opId = (String) retried.get().get("opId");
    assertThat(awaitTerminal("ctx", opId)).containsEntry("state", "succeeded");
  }

  @Test
  void malformed_names_are_400_before_reaching_helm() throws Exception {
    available(stubHelm(RECORDING_STUB));

    // Leading dash could be misread as a flag by helm's argv parsing.
    assertThat(
            post("ctx", "install", Map.of("name", "-x", "namespace", "apps", "chart", "c"))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            post("ctx", "uninstall", Map.of("name", "wp", "namespace", "-apps"))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            post("ctx", "install", Map.of("name", "wp", "namespace", "apps", "chart", "-c"))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // Underscores and capitals are not DNS-1123.
    assertThat(
            post("ctx", "install", Map.of("name", "bad_name", "namespace", "apps", "chart", "c"))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(
            post("ctx", "install", Map.of("name", "UPPER", "namespace", "apps", "chart", "c"))
                .getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);

    // A dotted release name is a legal DNS-1123 subdomain — not over-rejected.
    ResponseEntity<Map<String, Object>> ok =
        post("ctx", "install", Map.of("name", "my.release", "namespace", "apps", "chart", "c"));
    assertThat(ok.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(awaitTerminal("ctx", (String) ok.getBody().get("opId")))
        .containsEntry("state", "succeeded");
  }

  @Test
  void read_only_context_denies_writes_via_mutation_policy() {
    available(stubHelmUnchecked(RECORDING_STUB));
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));

    ResponseEntity<Map<String, Object>> denied =
        post("ro", "install", Map.of("name", "wp", "namespace", "apps", "chart", "c"));

    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "read_only")
        .containsEntry("context", "ro");
  }

  // ------------------------------------------------------------- REQ-106.4

  @Test
  void failing_op_surfaces_verbatim_stderr_and_exit_code() throws Exception {
    available(
        stubHelm(
            """
            echo "attempting $1"
            printf 'Error: cannot install: boom\\tverbatim <stuff> & more\\n' >&2
            printf '  cause: cluster said no\\n' >&2
            exit 3
            """));

    String opId =
        (String)
            post(
                    "ctx",
                    "install",
                    Map.of("name", "wp", "namespace", "apps", "chart", "bitnami/wordpress"))
                .getBody()
                .get("opId");

    Map<String, Object> status = awaitTerminal("ctx", opId);
    assertThat(status)
        .containsEntry("state", "failed")
        .containsEntry("exitCode", 3);
    assertThat((String) status.get("stderr"))
        .isEqualTo("Error: cannot install: boom\tverbatim <stuff> & more\n  cause: cluster said no\n");
    // Progress lines emitted before the failure are retained.
    assertThat((List<String>) status.get("progress")).contains("attempting install");
  }

  @Test
  void progress_is_a_bounded_ring_of_recent_lines() throws Exception {
    available(
        stubHelm(
            """
            i=1
            while [ "$i" -le 600 ]; do
              echo "line-$i"
              i=$((i + 1))
            done
            """));

    String opId =
        (String)
            post(
                    "ctx",
                    "uninstall",
                    Map.of("name", "wp", "namespace", "apps"))
                .getBody()
                .get("opId");

    Map<String, Object> status = awaitTerminal("ctx", opId);
    assertThat(status).containsEntry("state", "succeeded");
    List<String> progress = (List<String>) status.get("progress");
    assertThat(progress).hasSize(500);
    assertThat(progress.get(0)).isEqualTo("line-101");
    assertThat(progress.get(progress.size() - 1)).isEqualTo("line-600");
  }

  @Test
  void op_status_is_scoped_to_owner_and_context() throws Exception {
    available(stubHelm(RECORDING_STUB));
    OWNER.set("alice");
    String opId =
        (String)
            post(
                    "ctx",
                    "uninstall",
                    Map.of("name", "wp", "namespace", "apps"))
                .getBody()
                .get("opId");
    assertThat(awaitTerminal("ctx", opId)).containsEntry("state", "succeeded");

    // Another principal cannot read alice's op, even on the same context.
    OWNER.set("bob");
    assertThat(getOp("ctx", opId).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    // Even the owner cannot read it through a different context path.
    OWNER.set("alice");
    assertThat(getOp("other", opId).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(getOp("ctx", opId).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void unknown_context_and_unknown_op_are_404() throws Exception {
    available(stubHelm(RECORDING_STUB));

    ResponseEntity<Map<String, Object>> created =
        post("ghost", "install", Map.of("name", "wp", "namespace", "apps", "chart", "c"));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    assertThat(getOp("ctx", "no-such-op").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void missing_required_fields_are_400() throws Exception {
    available(stubHelm(RECORDING_STUB));

    // install without chart
    assertThat(
            post("ctx", "install", Map.of("name", "wp", "namespace", "apps")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // uninstall without namespace
    assertThat(post("ctx", "uninstall", Map.of("name", "wp")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // rollback without revision
    assertThat(
            post("ctx", "rollback", Map.of("name", "wp", "namespace", "apps")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    // upgrade without chart
    assertThat(
            post("ctx", "upgrade", Map.of("name", "wp", "namespace", "apps")).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
  }

  /** Same as {@link #stubHelm} for callers outside a throws-capable method. */
  private Path stubHelmUnchecked(String body) {
    try {
      return stubHelm(body);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }
}
