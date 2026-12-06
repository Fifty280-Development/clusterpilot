package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.cp.CpService;
import io.github.fifty280.cluster.pilot.cp.CpTestSupport;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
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
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-902 — the pod file-transfer endpoints:
 * {@code GET /api/clusters/{ctx}/pods/{ns}/{name}/cp/download} streams a
 * remote {@code tar cf -} archive; {@code PUT …/cp/upload} pipes a tar body
 * onto a remote {@code tar xf - -C <path>}.
 *
 * <p>The real {@link CpService} bean is swapped for one whose {@link
 * io.github.fifty280.cluster.pilot.cp.CpExecOpener} hands out {@link StubWatch}es, so the HTTP
 * gate — status matrix, tar bytes in and out, the exec command lines — is
 * exercised end-to-end without relying on the mock API server's exec
 * (websocket) fidelity (the {@code PortForwardsIT} precedent).
 *
 * <p>PUT is a mutating verb under {@code /api/clusters/**}:
 * {@code MutationPolicyInterceptor} denies a read-only context with
 * {@code 403 mutation_denied} before the controller runs.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class CpIT {

  private static KubernetesMockServer cluster;
  private static KubernetesClient adminClient;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
    adminClient = cluster.createClient();
  }

  @AfterAll
  static void stopCluster() {
    adminClient.close();
    shutdownQuietly(cluster);
  }

  /** One recorded exec open plus the stub watch it returned. */
  record Open(String namespace, String pod, String container, String[] command, StubWatch watch) {}

  /**
   * A stub non-interactive exec: pre-seeded stdout/stderr, stdin captured,
   * exit future completed eagerly or when stdin closes (the remote tar's
   * EOF — an upload's extract can only finish after it).
   */
  static final class StubWatch implements ExecWatch {
    final ByteArrayOutputStream stdin = new ByteArrayOutputStream();
    final CompletableFuture<Integer> exit = new CompletableFuture<>();
    final AtomicBoolean closed = new AtomicBoolean();
    private final InputStream stdout;
    private final InputStream stderr;
    private final OutputStream input;

    StubWatch(byte[] stdout, byte[] stderr, int exitCode, boolean exitOnStdinClose) {
      this.stdout = new ByteArrayInputStream(stdout);
      this.stderr = new ByteArrayInputStream(stderr);
      this.input =
          new OutputStream() {
            @Override
            public void write(int b) {
              stdin.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) {
              stdin.write(b, off, len);
            }

            @Override
            public void close() {
              if (exitOnStdinClose) {
                exit.complete(exitCode);
              }
            }
          };
      if (!exitOnStdinClose) {
        exit.complete(exitCode);
      }
    }

    @Override
    public OutputStream getInput() {
      return input;
    }

    @Override
    public InputStream getOutput() {
      return stdout;
    }

    @Override
    public InputStream getError() {
      return stderr;
    }

    @Override
    public InputStream getErrorChannel() {
      return InputStream.nullInputStream();
    }

    @Override
    public CompletableFuture<Integer> exitCode() {
      return exit;
    }

    @Override
    public void resize(int cols, int rows) {}

    @Override
    public void close() {
      closed.set(true);
    }
  }

  /** Records every exec open; configures what the next open serves or throws. */
  static final class CpStubControl {
    final List<Open> opens = new CopyOnWriteArrayList<>();
    volatile byte[] nextStdout = new byte[0];
    volatile byte[] nextStderr = new byte[0];
    volatile int nextExit = 0;
    volatile boolean exitOnStdinClose;
    volatile RuntimeException nextFailure;

    ExecWatch open(
        KubernetesClient client,
        String namespace,
        String pod,
        String container,
        String[] command) {
      RuntimeException failure = nextFailure;
      if (failure != null) {
        nextFailure = null;
        throw failure;
      }
      StubWatch watch = new StubWatch(nextStdout, nextStderr, nextExit, exitOnStdinClose);
      opens.add(new Open(namespace, pod, container, command, watch));
      return watch;
    }

    void reset() {
      opens.clear();
      nextStdout = new byte[0];
      nextStderr = new byte[0];
      nextExit = 0;
      exitOnStdinClose = false;
      nextFailure = null;
    }
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of("ctx", cluster.url("/"), "ro", cluster.url("/")));
    }

    @Bean
    CpStubControl cpStubControl() {
      return new CpStubControl();
    }

    /** The real service with the exec transport stubbed — no exec upgrade reaches the mock. */
    @Bean
    @Primary
    CpService stubCpService(
        ClusterConnectionManager connections,
        ConnectionOwnerResolver owners,
        CpStubControl control) {
      return new CpService(connections, owners, control::open);
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired CpStubControl control;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    control.reset();
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : List.of("ctx", "ro")) {
      try {
        connections.disconnect(ctx);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already disconnected
      }
    }
    // The CRUD dispatcher keeps state across tests — re-creating p1 must
    // not 409.
    adminClient.pods().inNamespace("ns").withName("p1").delete();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private void createPod(String ns, String name) {
    adminClient
        .pods()
        .inNamespace(ns)
        .resource(
            new PodBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace(ns)
                .endMetadata()
                .withNewSpec()
                .addNewContainer()
                .withName("app")
                .withImage("img")
                .endContainer()
                .endSpec()
                .build())
        .create();
  }

  private ResponseEntity<byte[]> download(String context, String query) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/pods/ns/p1/cp/download" + query),
        HttpMethod.GET,
        null,
        byte[].class);
  }

  private ResponseEntity<String> upload(String context, String query, byte[] body) {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.parseMediaType("application/x-tar"));
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/pods/ns/p1/cp/upload" + query),
        HttpMethod.PUT,
        new HttpEntity<>(body, headers),
        String.class);
  }

  // ------------------------------------------------------------- REQ-902.1

  @Test
  void download_streams_the_tar_archive() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("app.log", "log-data".getBytes(StandardCharsets.UTF_8));
    control.nextStdout = tar;

    ResponseEntity<byte[]> response = download("ctx", "?path=/var/log/app.log");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getHeaders().getContentType().toString())
        .isEqualTo("application/x-tar");
    assertThat(response.getHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION))
        .contains("attachment");
    assertThat(response.getBody()).isEqualTo(tar);

    Open open = control.opens.get(0);
    assertThat(open.namespace()).isEqualTo("ns");
    assertThat(open.pod()).isEqualTo("p1");
    assertThat(open.container()).isNull();
    assertThat(open.command()).containsExactly("tar", "cf", "-", "-C", "/var/log", "app.log");
    assertThat(open.watch().closed.get()).isTrue();
  }

  @Test
  void download_passes_container_to_the_exec() {
    createPod("ns", "p1");
    control.nextStdout = CpTestSupport.tarOf("f", new byte[] {1});

    ResponseEntity<byte[]> response =
        download("ctx", "?path=/f&container=sidecar");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(control.opens.get(0).container()).isEqualTo("sidecar");
  }

  @Test
  void download_missing_or_blank_path_is_400() {
    createPod("ns", "p1");
    assertThat(download("ctx", "").getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(download("ctx", "?path=").getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(download("ctx", "?path=+").getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(control.opens).as("no exec opened for a bad request").isEmpty();
  }

  @Test
  void download_unknown_context_or_pod_is_404() {
    assertThat(download("ghost", "?path=/f").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

    createPod("ns", "p1");
    ResponseEntity<String> ghostPod =
        restTemplate.exchange(
            api("/api/clusters/ctx/pods/ns/ghost/cp/download?path=/f"),
            HttpMethod.GET,
            null,
            String.class);
    assertThat(ghostPod.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(ghostPod.getBody()).contains("pod not found");
  }

  @Test
  void download_exec_open_failure_is_502() {
    createPod("ns", "p1");
    control.nextFailure = new RuntimeException("upgrade refused");

    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/ctx/pods/ns/p1/cp/download?path=/f"),
            HttpMethod.GET,
            null,
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).contains("error");
  }

  @Test
  void download_remote_tar_failure_is_502() {
    createPod("ns", "p1");
    control.nextExit = 1;
    control.nextStderr = "tar: /nope: Cannot stat: No such file or directory"
        .getBytes(StandardCharsets.UTF_8);

    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/ctx/pods/ns/p1/cp/download?path=/nope"),
            HttpMethod.GET,
            null,
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).contains("Cannot stat");
  }

  @Test
  void download_on_a_readonly_context_is_allowed() {
    // GET is a safe method — the mutation policy never sees it.
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    control.nextStdout = tar;

    ResponseEntity<byte[]> response = download("ro", "?path=/f");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).isEqualTo(tar);
  }

  // ------------------------------------------------------------- REQ-902.2

  @Test
  void upload_pipes_the_tar_body_to_remote_stdin() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("app.log", "log-data".getBytes(StandardCharsets.UTF_8));
    control.exitOnStdinClose = true; // extract finishes on stdin EOF

    ResponseEntity<String> response = upload("ctx", "?path=/data", tar);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    Open open = control.opens.get(0);
    assertThat(open.namespace()).isEqualTo("ns");
    assertThat(open.pod()).isEqualTo("p1");
    assertThat(open.command()).containsExactly("tar", "xf", "-", "-C", "/data");
    assertThat(open.watch().stdin.toByteArray()).isEqualTo(tar);
    assertThat(open.watch().closed.get()).isTrue();
  }

  @Test
  void upload_with_container_scopes_the_exec() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    control.exitOnStdinClose = true;

    ResponseEntity<String> response =
        upload("ctx", "?path=/d&container=sidecar", tar);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(control.opens.get(0).container()).isEqualTo("sidecar");
  }

  @Test
  void upload_missing_path_is_400() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    assertThat(upload("ctx", "", tar).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(upload("ctx", "?path=", tar).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(control.opens).isEmpty();
  }

  @Test
  void upload_rejects_non_tar_and_empty_bodies() {
    createPod("ns", "p1");
    byte[] junk = "definitely not a tar archive".getBytes(StandardCharsets.UTF_8);
    assertThat(upload("ctx", "?path=/d", junk).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(upload("ctx", "?path=/d", new byte[0]).getStatusCode())
        .isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(control.opens).as("no exec opened for a rejected body").isEmpty();
  }

  @Test
  void upload_unknown_context_or_pod_is_404() {
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    assertThat(upload("ghost", "?path=/d", tar).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);

    createPod("ns", "p1");
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.parseMediaType("application/x-tar"));
    ResponseEntity<String> ghostPod =
        restTemplate.exchange(
            api("/api/clusters/ctx/pods/ns/ghost/cp/upload?path=/d"),
            HttpMethod.PUT,
            new HttpEntity<>(tar, headers),
            String.class);
    assertThat(ghostPod.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void upload_on_a_readonly_context_is_mutation_denied() {
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/clusters/ro/pods/ns/p1/cp/upload?path=/d"),
            HttpMethod.PUT,
            new HttpEntity<>(tar, tarHeaders()),
            new ParameterizedTypeReference<>() {});
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("context", "ro");
    assertThat(control.opens).as("no exec opened for a denied upload").isEmpty();
  }

  @Test
  void upload_remote_extract_failure_is_502() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    control.exitOnStdinClose = true;
    control.nextExit = 2;
    control.nextStderr = "tar: /d: Cannot mkdir: Permission denied"
        .getBytes(StandardCharsets.UTF_8);

    ResponseEntity<String> response = upload("ctx", "?path=/d", tar);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).contains("exit 2");
  }

  @Test
  void upload_exec_open_failure_is_502() {
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    control.nextFailure = new RuntimeException("upgrade refused");

    ResponseEntity<String> response = upload("ctx", "?path=/d", tar);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
  }

  private static HttpHeaders tarHeaders() {
    HttpHeaders headers = new HttpHeaders();
    headers.setContentType(MediaType.parseMediaType("application/x-tar"));
    return headers;
  }
}
