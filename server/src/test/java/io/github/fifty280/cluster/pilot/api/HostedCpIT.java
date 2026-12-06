package io.github.fifty280.cluster.pilot.api;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.cp.CpService;
import io.github.fifty280.cluster.pilot.cp.CpTestSupport;
import io.github.fifty280.cluster.pilot.hosted.MockOidcServer;
import io.github.fifty280.cluster.pilot.hosted.authz.VisibleContextCache;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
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
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-914 — pod file transfer under the hosted profile. {@code
 * CpController}/{@code CpService} are unprofiled, so the cp routes are
 * live under hosted with two hosted-native gates in front of them:
 *
 * <ul>
 *   <li><b>Owner scoping.</b> {@code CpService} resolves the session via
 *       {@code connections.session(owners.current(), ctx)} — the
 *       authenticated principal's {@code (owner, context)} session. A
 *       context outside the caller's visible set is cut by {@code
 *       ClusterAuthorizationInterceptor}'s flat {@code 404} before the
 *       controller runs (invisible == unknown); a visible-but-never-
 *       connected context falls through to the service's {@code
 *       UnknownConnectionException} → {@code 404}.
 *   <li><b>Mutation policy.</b> {@code PUT …/cp/upload} is a mutating
 *       verb under {@code /api/clusters/**}: {@code
 *       MutationPolicyInterceptor} denies a read-only connection with
 *       {@code 403 mutation_denied} before the controller runs — the
 *       identical gate {@link CpIT} proves under local. {@code GET
 *       …/cp/download} is a safe method and passes on any protection.
 * </ul>
 *
 * <p>The exec transport is stubbed exactly as {@link CpIT} does — a
 * {@code @Primary} {@link CpService} whose {@link
 * io.github.fifty280.cluster.pilot.cp.CpExecOpener} hands out {@link StubWatch}es — so the
 * HTTP gate (status matrix, tar bytes, exec command lines) is exercised
 * without relying on the mock API server's exec (websocket) fidelity.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedCpIT {

  private static final String USER_A = "user-a";
  private static final String USER_B = "user-b";

  private static MockOidcServer oidc;
  private static KubernetesMockServer cluster;
  private static KubernetesClient adminClient;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    registry.add(
        "clusterpilot.hosted.vault.key",
        () -> Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:hosted-cp-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @BeforeAll
  static void startClusters() {
    cluster = startMockServer();
    adminClient = cluster.createClient();
  }

  @AfterAll
  static void stopAll() {
    adminClient.close();
    shutdownQuietly(cluster);
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  /** One recorded exec open plus the stub watch it returned (the {@link CpIT} seam). */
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
  @Autowired JdbcTemplate jdbc;
  @Autowired VisibleContextCache visibleContexts;
  @Autowired CpStubControl control;

  /** Disconnects to run after each test. */
  private final List<Runnable> disconnects = new ArrayList<>();

  @BeforeEach
  void clean() {
    jdbc.update("DELETE FROM user_kubeconfigs");
    visibleContexts.invalidateAll();
    control.reset();
  }

  @AfterEach
  void tearDown() {
    for (Runnable disconnect : disconnects) {
      disconnect.run();
    }
    disconnects.clear();
    // The mock's CRUD dispatcher keeps state across tests — re-creating p1
    // must not 409.
    adminClient.pods().inNamespace("ns").withName("p1").delete();
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  // ---------------------------------------------------------------- tokens

  private static HttpHeaders userAHeaders() {
    return bearer(USER_A, Map.of("groups", List.of("team-x")));
  }

  private static HttpHeaders userBHeaders() {
    return bearer(USER_B, Map.of("groups", List.of("team-y")));
  }

  private static HttpHeaders bearer(String subject, Map<String, Object> claims) {
    HttpHeaders headers = new HttpHeaders();
    headers.add("Authorization", "Bearer " + oidc.bearerToken(subject, claims));
    return headers;
  }

  // ------------------------------------------------------------- api calls

  private void upload(HttpHeaders headers, String name, String kubeconfigYaml) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.putAll(headers);
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add(
        "file",
        new ByteArrayResource(kubeconfigYaml.getBytes(StandardCharsets.UTF_8)) {
          @Override
          public String getFilename() {
            return "kubeconfig.yaml";
          }
        });
    ResponseEntity<String> response =
        restTemplate.postForEntity(
            api("/api/kubeconfigs"), new HttpEntity<>(body, multipart), String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
  }

  private void connectAndTrack(HttpHeaders headers, String context, String protection) {
    Object body = protection == null ? null : Map.of("protection", protection);
    ResponseEntity<String> response =
        restTemplate.exchange(
            api("/api/clusters/" + context + "/connect"),
            HttpMethod.POST,
            new HttpEntity<>(body, headers),
            String.class);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    disconnects.add(
        () ->
            restTemplate.exchange(
                api("/api/clusters/" + context + "/disconnect"),
                HttpMethod.POST,
                new HttpEntity<>(headers),
                String.class));
  }

  private ResponseEntity<byte[]> download(HttpHeaders headers, String context, String query) {
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/pods/ns/p1/cp/download" + query),
        HttpMethod.GET,
        new HttpEntity<>(headers),
        byte[].class);
  }

  private ResponseEntity<String> uploadTar(
      HttpHeaders headers, String context, String query, byte[] body) {
    HttpHeaders tar = new HttpHeaders();
    if (headers != null) {
      tar.putAll(headers);
    }
    tar.setContentType(MediaType.parseMediaType("application/x-tar"));
    return restTemplate.exchange(
        api("/api/clusters/" + context + "/pods/ns/p1/cp/upload" + query),
        HttpMethod.PUT,
        new HttpEntity<>(body, tar),
        String.class);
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

  // ---------------------------------------------------------------- REQ-914

  @Test
  void download_streams_the_tar_for_the_context_owner() {
    // A owns "ctx" (vault kubeconfig), connects OPEN — the hosted authz
    // interceptor admits the context and the service resolves A's own
    // (owner, context) session. GET is safe: no mutation gate at all.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    connectAndTrack(userAHeaders(), "ctx", "OPEN");
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("app.log", "log-data".getBytes(StandardCharsets.UTF_8));
    control.nextStdout = tar;

    ResponseEntity<byte[]> response = download(userAHeaders(), "ctx", "?path=/var/log/app.log");

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getHeaders().getContentType().toString())
        .isEqualTo("application/x-tar");
    assertThat(response.getBody()).isEqualTo(tar);

    Open open = control.opens.get(0);
    assertThat(open.namespace()).isEqualTo("ns");
    assertThat(open.pod()).isEqualTo("p1");
    assertThat(open.command()).containsExactly("tar", "cf", "-", "-C", "/var/log", "app.log");
    assertThat(open.watch().closed.get()).isTrue();
  }

  @Test
  void upload_pipes_the_tar_body_for_the_context_owner() {
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    connectAndTrack(userAHeaders(), "ctx", "OPEN");
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("app.log", "log-data".getBytes(StandardCharsets.UTF_8));
    control.exitOnStdinClose = true; // extract finishes on stdin EOF

    ResponseEntity<String> response = uploadTar(userAHeaders(), "ctx", "?path=/data", tar);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    Open open = control.opens.get(0);
    assertThat(open.command()).containsExactly("tar", "xf", "-", "-C", "/data");
    assertThat(open.watch().stdin.toByteArray()).isEqualTo(tar);
    assertThat(open.watch().closed.get()).isTrue();
  }

  @Test
  void upload_on_a_readonly_connection_is_mutation_denied() {
    // PUT is a mutating verb under /api/clusters/** — the interceptor
    // denies before the controller runs, under hosted exactly as CpIT
    // proves under local.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    connectAndTrack(userAHeaders(), "ctx", "READ_ONLY");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});

    ResponseEntity<Map<String, Object>> denied =
        restTemplate.exchange(
            api("/api/clusters/ctx/pods/ns/p1/cp/upload?path=/d"),
            HttpMethod.PUT,
            new HttpEntity<>(tar, tarHeaders(userAHeaders())),
            new ParameterizedTypeReference<>() {});

    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(denied.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("context", "ctx");
    assertThat(control.opens).as("no exec opened for a denied upload").isEmpty();
  }

  @Test
  void download_on_a_readonly_connection_is_allowed() {
    // The safe GET never reaches the mutation policy — a read-only hosted
    // session can still cp out of the pod.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    connectAndTrack(userAHeaders(), "ctx", "READ_ONLY");
    createPod("ns", "p1");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});
    control.nextStdout = tar;

    ResponseEntity<byte[]> response = download(userAHeaders(), "ctx", "?path=/f");
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).isEqualTo(tar);
  }

  @Test
  void cp_on_an_invisible_context_is_a_flat_404() {
    // B names A's context: the hosted authz interceptor's flat 404 —
    // invisible is indistinguishable from a ghost context, and identical
    // for the safe GET and the mutating PUT.
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    connectAndTrack(userAHeaders(), "ctx", "OPEN");
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});

    assertThat(download(userBHeaders(), "ctx", "?path=/f").getStatusCode())
        .as("B's download on A's context is invisible == unknown")
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(uploadTar(userBHeaders(), "ctx", "?path=/d", tar).getStatusCode())
        .as("B's upload on A's context is invisible == unknown")
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(download(userBHeaders(), "ghost-ctx", "?path=/f").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(control.opens).as("no exec opened for a denied caller").isEmpty();
  }

  @Test
  void cp_on_a_visible_but_disconnected_context_is_404() {
    // "ctx" sits in A's visible set but was never connected — the service's
    // UnknownConnectionException maps to 404 (same verdict as CpIT's ghost
    // context under local).
    upload(userAHeaders(), "a-config", kubeconfigYaml("ctx", cluster.url("/")));
    byte[] tar = CpTestSupport.tarOf("f", new byte[] {1});

    assertThat(download(userAHeaders(), "ctx", "?path=/f").getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(uploadTar(userAHeaders(), "ctx", "?path=/d", tar).getStatusCode())
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(control.opens).isEmpty();
  }

  @Test
  void unauthenticated_cp_requests_are_denied() {
    // The hosted security filter answers before any interceptor or
    // controller: 401 on the safe read, 403 on the mutating verb (the
    // Phase6EndpointScopingIT contract).
    assertThat(download(null, "ctx", "?path=/f").getStatusCode())
        .isEqualTo(HttpStatus.UNAUTHORIZED);
    assertThat(
            uploadTar(null, "ctx", "?path=/d", CpTestSupport.tarOf("f", new byte[] {1}))
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);
  }

  private static HttpHeaders tarHeaders(HttpHeaders auth) {
    HttpHeaders headers = new HttpHeaders();
    headers.putAll(auth);
    headers.setContentType(MediaType.parseMediaType("application/x-tar"));
    return headers;
  }
}
