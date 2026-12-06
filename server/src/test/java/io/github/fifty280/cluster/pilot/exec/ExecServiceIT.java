package io.github.fifty280.cluster.pilot.exec;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.github.fifty280.cluster.pilot.exec.ExecServiceIT.TestBeans;
import io.github.fifty280.cluster.pilot.watch.SubscriptionAuthorizer;
import io.github.fifty280.cluster.pilot.watch.WatchHub;
import io.github.fifty280.cluster.pilot.watch.WsTestClient;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-102.1 — the {@code exec} channel producer: a WS subscribe opens one
 * {@code pods/exec} (Fabric8 {@link ExecWatch}, TTY) per {@code (owner,
 * subscription)}; stdout/stderr chunks reach the subscriber as base64
 * {@code ExecFrame}s; {@code exec-input} bytes land on the exec's stdin;
 * {@code exec-resize} applies TTY dims; the last unsubscribe or a socket
 * close kills the exec.
 *
 * <p>The remote exec open is stubbed through the {@code openExec} seam —
 * the test {@link ExecService} bean replaces the component (same bean name
 * + bean-override enabled) with a subclass returning {@link StubExecWatch}es,
 * so no real {@code pods/exec} upgrade ever reaches the mock API server
 * (kubernetes-server-mock exec fidelity is not assumed).
 */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = "spring.main.allow-bean-definition-overriding=true")
@ActiveProfiles("local")
@Import(TestBeans.class)
class ExecServiceIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  /** A recorded {@code openExec} call plus the stub watch it returned. */
  record Open(String namespace, String pod, String container, String[] command, StubExecWatch watch) {}

  /**
   * A remote-side exec stream with fabric8-7.9.0 {@code
   * ExecWatchInputStream} honesty: {@code read()} parks until a byte chunk
   * arrives or the stream's <i>own</i> {@link #close()} runs — there is no
   * EOF-on-watch-close, because the real {@code ExecWebSocketListener}
   * never calls {@code onExit}/{@code close} on its input streams (bytecode
   * verified: {@code ExecWatchInputStream.onExit} has zero callers in the
   * 7.9.0 jar). {@link #readWokeAfterClose} records that a parked {@code
   * read()} actually unwound after close — the pump-release assertion.
   */
  static final class RemoteStream extends InputStream {
    private final BlockingQueue<byte[]> chunks = new LinkedBlockingQueue<>();
    final AtomicBoolean closed = new AtomicBoolean();
    final AtomicBoolean readWokeAfterClose = new AtomicBoolean();
    private byte[] current;
    private int pos;

    /** Remote-side byte chunk — what the apiserver frame would carry. */
    void feed(byte[] bytes) {
      chunks.add(bytes);
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      while (current == null) {
        if (closed.get()) {
          readWokeAfterClose.set(true);
          throw new IOException("closed");
        }
        try {
          current = chunks.poll(50, TimeUnit.MILLISECONDS);
          pos = 0;
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("interrupted", e);
        }
      }
      int n = Math.min(len, current.length - pos);
      System.arraycopy(current, pos, b, off, n);
      pos += n;
      if (pos == current.length) {
        current = null;
      }
      return n;
    }

    @Override
    public void close() {
      // Same shape as ExecWatchInputStream.close(): flag + wake parked
      // readers with IOException("closed") — never an EOF (-1).
      closed.set(true);
    }
  }

  /**
   * Test-side exec endpoint: a stub {@link ExecWatch} shaped like a real
   * {@code redirecting*}-mode watch — the remote side's stdout/stderr are
   * owned by the watch and read through {@link #getOutput()}/{@link
   * #getError()}, while stdin either captures written bytes or echoes them
   * back onto the remote stdout — what a real {@code sh -i} does with
   * typed input.
   *
   * <p>fabric8-7.9.0 honest: {@link #close()} sends only the websocket
   * close — it does <b>not</b> EOF or close the {@link RemoteStream}s, so
   * the service must reap them itself or its pump threads park forever.
   */
  static final class StubExecWatch implements ExecWatch {
    final ByteArrayOutputStream stdin = new ByteArrayOutputStream();
    final CompletableFuture<Integer> exit = new CompletableFuture<>();
    final AtomicBoolean closed = new AtomicBoolean();
    final AtomicInteger cols = new AtomicInteger(-1);
    final AtomicInteger rows = new AtomicInteger(-1);
    final RemoteStream stdoutSource = new RemoteStream();
    final RemoteStream stderrSource = new RemoteStream();
    private final OutputStream input;

    StubExecWatch(boolean echoStdin) {
      this.input =
          new OutputStream() {
            @Override
            public void write(int b) {
              stdin.write(b);
              if (echoStdin) {
                stdoutSource.feed(new byte[] {(byte) b});
              }
            }

            @Override
            public void write(byte[] b, int off, int len) {
              stdin.write(b, off, len);
              if (echoStdin) {
                stdoutSource.feed(Arrays.copyOfRange(b, off, off + len));
              }
            }
          };
    }

    /** Test-side write of remote stdout onto the watch's stream. */
    void emitStdout(String text) {
      stdoutSource.feed(text.getBytes(StandardCharsets.UTF_8));
    }

    /** Test-side write of remote stderr onto the watch's stream. */
    void emitStderr(String text) {
      stderrSource.feed(text.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public OutputStream getInput() {
      return input;
    }

    @Override
    public InputStream getOutput() {
      return stdoutSource;
    }

    @Override
    public InputStream getError() {
      return stderrSource;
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
    public void resize(int cols, int rows) {
      this.cols.set(cols);
      this.rows.set(rows);
    }

    @Override
    public void close() {
      // fabric8 7.9.0 honest: ExecWebSocketListener.close() → sendClose —
      // the pump streams are NOT touched (no EOF, no close). Whatever
      // unblocks a parked read() must come from the session itself.
      closed.set(true);
    }
  }

  /** Records every {@code openExec} call and hands out stub watches. */
  static final class ExecStubControl {
    final List<Open> opens = new CopyOnWriteArrayList<>();
    volatile boolean echoStdin = true;

    ExecWatch open(
        String namespace, String pod, String container, String[] command) {
      StubExecWatch watch = new StubExecWatch(echoStdin);
      opens.add(new Open(namespace, pod, container, command, watch));
      return watch;
    }

    void reset() {
      opens.clear();
      echoStdin = true;
    }
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of("ctx", cluster.url("/")));
    }

    @Bean
    ExecStubControl execStubControl() {
      return new ExecStubControl();
    }

    /**
     * Replaces the component-scanned {@link ExecService} (same bean name +
     * bean-override enabled in this test) with a subclass interposing stub
     * {@link ExecWatch}es through the {@code openExec} seam.
     */
    @Bean
    ExecService execService(
        ClusterConnectionManager connections,
        WatchHub hub,
        SubscriptionAuthorizer authorizer,
        ExecStubControl control) {
      return new ExecService(connections, hub, authorizer) {
        @Override
        ExecWatch openExec(
            KubernetesClient client,
            String namespace,
            String pod,
            String container,
            String[] command) {
          return control.open(namespace, pod, container, command);
        }
      };
    }
  }

  @LocalServerPort int port;

  @Autowired ClusterConnectionManager connections;
  @Autowired ExecService execService;
  @Autowired ExecStubControl control;

  private WsTestClient ws;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ctx", ProtectionState.OPEN));
    control.reset();
    ws = WsTestClient.connect(port);
  }

  @AfterEach
  void tearDown() throws IOException {
    if (ws != null) {
      ws.close();
    }
    // ws.close() returns once the close is sent — the server's reaping of
    // the session's subscriptions (and the producer release they trigger)
    // is async. Wait for it, or the next test's subscribe can land on the
    // dead session's bucket and never start a fresh producer.
    await("exec sessions released", TIMEOUT, () -> execService.sessionCount() == 0);
    try {
      connections.disconnect("ctx");
    } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
      // already disconnected
    }
  }

  // ---------------------------------------------------------------- helpers

  private static String execSubscribe(
      String type, String context, String namespace, String pod, String container) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", type);
    node.put("channel", "exec");
    node.put("context", context);
    node.put("namespace", namespace);
    ObjectNode params = node.putObject("params");
    params.put("pod", pod);
    if (container != null) {
      params.put("container", container);
    }
    return node.toString();
  }

  private static String execInput(
      String context, String ns, String pod, String container, String base64Data) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "exec-input");
    node.put("channel", "exec");
    node.put("context", context);
    node.put("namespace", ns);
    node.put("kind", pod);
    ObjectNode params = node.putObject("params");
    params.put("data", base64Data);
    if (container != null) {
      params.put("container", container);
    }
    return node.toString();
  }

  private static String execResize(String context, String ns, String pod, int cols, int rows) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("type", "exec-resize");
    node.put("channel", "exec");
    node.put("context", context);
    node.put("namespace", ns);
    node.put("kind", pod);
    ObjectNode params = node.putObject("params");
    params.put("cols", cols);
    params.put("rows", rows);
    return node.toString();
  }

  private String subscribe(String pod) throws IOException {
    return subscribe(pod, null);
  }

  private String subscribe(String pod, String container) throws IOException {
    ws.send(execSubscribe("subscribe", "ctx", "ns", pod, container));
    JsonNode ack = ws.nextFrame("subscribed ack");
    assertThat(ack.get("type").asString()).isEqualTo("subscribed");
    assertThat(ack.get("channel").asString()).isEqualTo("exec");
    return ack.get("kind").asString();
  }

  private Open openForContainer(String container) {
    return control.opens.stream()
        .filter(open -> container.equals(open.container()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no exec opened for container " + container));
  }

  private Open awaitOpen(int index) {
    await("exec opened", TIMEOUT, () -> control.opens.size() > index);
    return control.opens.get(index);
  }

  /** Next {@code exec} frame carrying a byte payload (notices skipped). */
  private JsonNode nextExecData() {
    long deadline = System.nanoTime() + timeout(TIMEOUT).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = ws.pollFrame(Duration.ofMillis(200));
      if (frame != null
          && "exec".equals(frame.path("type").asString())
          && frame.path("payload").hasNonNull("data")) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for an exec data frame");
  }

  private static String b64(String text) {
    return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
  }

  private static String decode(JsonNode data) {
    return new String(Base64.getDecoder().decode(data.asString()), StandardCharsets.UTF_8);
  }

  // ------------------------------------------------------------------ tests

  @Test
  void subscribe_streams_stdout_and_unsubscribe_kills() throws Exception {
    assertThat(subscribe("p1")).isEqualTo("p1");

    Open open = awaitOpen(0);
    assertThat(open.namespace()).isEqualTo("ns");
    assertThat(open.pod()).isEqualTo("p1");
    assertThat(open.container()).isNull(); // subscription did not name one
    assertThat(open.command()).containsExactly("sh", "-i");
    await("exec counted as open", TIMEOUT, () -> execService.openExecCount() == 1);

    // Remote stdout → a base64 stdout frame routed to this pod's subscriber.
    open.watch().emitStdout("hello $ ");
    JsonNode frame = nextExecData();
    assertThat(frame.get("channel").asString()).isEqualTo("exec");
    assertThat(frame.get("context").asString()).isEqualTo("ctx");
    assertThat(frame.get("namespace").asString()).isEqualTo("ns");
    assertThat(frame.get("kind").asString()).isEqualTo("p1");
    JsonNode payload = frame.get("payload");
    assertThat(payload.get("stream").asString()).isEqualTo("stdout");
    assertThat(decode(payload.get("data"))).isEqualTo("hello $ ");

    // The last unsubscribe kills the exec — no leaked ExecWatch.
    ws.send(execSubscribe("unsubscribe", "ctx", "ns", "p1", null));
    await("exec watch closed", TIMEOUT, () -> open.watch().closed.get());
    await("session released", TIMEOUT, () -> execService.sessionCount() == 0);
    await("no live execs", TIMEOUT, () -> execService.openExecCount() == 0);
  }

  @Test
  void exec_input_writes_stdin_and_the_shell_echoes_it_back() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    ws.send(execInput("ctx", "ns", "p1", null, b64("ls -l\n")));

    // The decoded bytes land on the exec's stdin stream…
    await("stdin written", TIMEOUT, () -> "ls -l\n".equals(open.watch().stdin.toString()));
    // …and the (stubbed) shell echo comes back as a stdout frame.
    JsonNode frame = nextExecData();
    assertThat(frame.get("payload").get("stream").asString()).isEqualTo("stdout");
    assertThat(decode(frame.get("payload").get("data"))).isEqualTo("ls -l\n");
  }

  @Test
  void exec_resize_applies_tty_dimensions() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    ws.send(execResize("ctx", "ns", "p1", 132, 43));

    await("resize applied", TIMEOUT,
        () -> open.watch().cols.get() == 132 && open.watch().rows.get() == 43);
  }

  @Test
  void exec_input_for_an_unsubscribed_pod_does_not_reach_the_exec() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    // Session holds an exec subscription for p1 only — stdin naming another
    // pod must not be delivered anywhere (self-validation contract).
    ws.send(execInput("ctx", "ns", "p2", null, b64("BAD")));
    ws.send(execInput("ctx", "ns", "p1", null, b64("OK")));

    await("only the subscribed pod's input arrived", TIMEOUT,
        () -> "OK".equals(open.watch().stdin.toString()));
  }

  @Test
  void socket_close_cleans_up_the_exec() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    ws.close();

    await("exec watch closed on socket close", TIMEOUT, () -> open.watch().closed.get());
    await("session released", TIMEOUT, () -> execService.sessionCount() == 0);
    await("no live execs", TIMEOUT, () -> execService.openExecCount() == 0);
  }

  @Test
  void two_sessions_on_one_subscription_share_a_single_exec() throws Exception {
    // Same-pod dedupe: an identical exec subscription from a second socket of
    // the same owner attaches to the running exec — the lifecycle seam only
    // fires first-subscriber / last-unsubscriber per (owner, key).
    long alreadyOpened = execService.execsOpenedTotal(); // cumulative counter
    subscribe("p1");
    Open open = awaitOpen(0);

    WsTestClient wsB = WsTestClient.connect(port);
    try {
      wsB.send(execSubscribe("subscribe", "ctx", "ns", "p1", null));
      assertThat(wsB.nextFrame("subscribed ack").get("type").asString())
          .isEqualTo("subscribed");
      // No second remote open — one exec feeds both sockets.
      await("still exactly one exec", Duration.ofSeconds(1),
          () -> control.opens.size() == 1
              && execService.execsOpenedTotal() - alreadyOpened == 1);

      // First socket leaving is not the last unsubscriber — exec survives.
      ws.send(execSubscribe("unsubscribe", "ctx", "ns", "p1", null));
      await("exec still open for the remaining session", Duration.ofSeconds(1),
          () -> !open.watch().closed.get() && execService.sessionCount() == 1);
    } finally {
      wsB.close();
    }

    await("exec closed when the last session left", TIMEOUT,
        () -> open.watch().closed.get());
    await("session released", TIMEOUT, () -> execService.sessionCount() == 0);
  }

  @Test
  void exec_input_with_a_container_param_reaches_only_that_containers_exec() throws Exception {
    // One session, two same-pod execs on different containers — the message's
    // params.container must steer input to exactly the named container.
    subscribe("p1", "app");
    subscribe("p1", "sidecar");
    await("both container execs opened", TIMEOUT, () -> control.opens.size() == 2);
    Open app = openForContainer("app");
    Open sidecar = openForContainer("sidecar");

    ws.send(execInput("ctx", "ns", "p1", "sidecar", b64("sidecar-cmd\n")));

    await("input routed to the named container only", TIMEOUT,
        () -> "sidecar-cmd\n".equals(sidecar.watch().stdin.toString()));
    assertThat(app.watch().stdin.toString()).isEmpty();
  }

  @Test
  void exec_input_naming_an_unsubscribed_container_is_dropped() throws Exception {
    subscribe("p1", "app");
    subscribe("p1", "sidecar");
    await("both container execs opened", TIMEOUT, () -> control.opens.size() == 2);
    Open app = openForContainer("app");
    Open sidecar = openForContainer("sidecar");

    // "bogus" matches neither container — it must drop, never steer to a
    // same-pod fallback exec. "OK" proves ordering: inbound messages are
    // handled sequentially, so once it lands the bogus one is resolved.
    ws.send(execInput("ctx", "ns", "p1", "bogus", b64("BAD")));
    ws.send(execInput("ctx", "ns", "p1", "app", b64("OK")));

    await("only the exact-match input arrived", TIMEOUT,
        () -> "OK".equals(app.watch().stdin.toString()));
    assertThat(sidecar.watch().stdin.toString()).isEmpty();
  }

  @Test
  void exec_input_without_a_container_falls_back_to_a_same_pod_exec() throws Exception {
    subscribe("p1", "app");
    subscribe("p1", "sidecar");
    await("both container execs opened", TIMEOUT, () -> control.opens.size() == 2);
    Open app = openForContainer("app");
    Open sidecar = openForContainer("sidecar");

    // No container param — pod-scoped input still reaches an exec (the
    // pod-default contract), exactly one of the two.
    ws.send(execInput("ctx", "ns", "p1", null, b64("default\n")));

    await("pod-scoped input lands on exactly one exec", TIMEOUT,
        () -> app.watch().stdin.size() + sidecar.watch().stdin.size() == 8);
  }

  @Test
  void stderr_and_exit_reach_the_subscriber() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    open.watch().emitStderr("permission denied");
    JsonNode err = nextExecData();
    assertThat(err.get("payload").get("stream").asString()).isEqualTo("stderr");
    assertThat(decode(err.get("payload").get("data"))).isEqualTo("permission denied");

    open.watch().exit.complete(7);
    JsonNode exit = ws.nextFrameOfType("exec");
    long deadline = System.nanoTime() + timeout(TIMEOUT).toNanos();
    while (!"exit".equals(exit.path("payload").path("stream").asString())) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("timed out waiting for the exit frame");
      }
      exit = ws.nextFrameOfType("exec");
    }
    assertThat(exit.get("payload").get("notice").asString()).isEqualTo("exit-code:7");
  }

  /**
   * FIX-review-exec-piped-streams: fabric8 7.9.0's {@code
   * ExecWebSocketListener} never EOFs or closes its pump streams —
   * {@code watch.close()} sends only the websocket close. The session must
   * therefore close the streams it pumped, or every exec leaves a parked
   * pump thread for the rest of the process lifetime. The stderr pump is
   * the sharper half of this pin: under TTY the apiserver never sends
   * channel-2 bytes, so it is parked idle from {@code open()} onward.
   */
  @Test
  void unsubscribe_releases_the_pump_threads_the_watch_close_cannot() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);
    open.watch().emitStdout("hello $ "); // stdout pump cycles once, then parks
    nextExecData();

    ws.send(execSubscribe("unsubscribe", "ctx", "ns", "p1", null));

    await("exec watch closed", TIMEOUT, () -> open.watch().closed.get());
    // The streams were closed by the session (the stub's watch.close does
    // not touch them), and the close actually woke the parked read()s.
    await("session closed the pump streams", TIMEOUT,
        () -> open.watch().stdoutSource.closed.get()
            && open.watch().stderrSource.closed.get());
    await("parked pumps unwound", TIMEOUT,
        () -> open.watch().stdoutSource.readWokeAfterClose.get()
            && open.watch().stderrSource.readWokeAfterClose.get());
  }

  /**
   * Remote-exit leg of the same leak: process exit completes {@code
   * exitCode} (the exit frame emits) but — like {@code watch.close()} —
   * never EOFs the pump streams. The unwind must come from the session's
   * own close path, not from the exit future.
   */
  @Test
  void remote_exit_then_unsubscribe_releases_the_pump_threads() throws Exception {
    subscribe("p1");
    Open open = awaitOpen(0);

    open.watch().exit.complete(0);
    await("exit frame emitted", TIMEOUT, () -> {
      JsonNode frame = ws.pollFrame(Duration.ofMillis(200));
      return frame != null
          && "exec".equals(frame.path("type").asString())
          && "exit".equals(frame.path("payload").path("stream").asString());
    });

    ws.send(execSubscribe("unsubscribe", "ctx", "ns", "p1", null));

    await("exec watch closed", TIMEOUT, () -> open.watch().closed.get());
    await("session closed the pump streams", TIMEOUT,
        () -> open.watch().stdoutSource.closed.get()
            && open.watch().stderrSource.closed.get());
    await("parked pumps unwound", TIMEOUT,
        () -> open.watch().stdoutSource.readWokeAfterClose.get()
            && open.watch().stderrSource.readWokeAfterClose.get());
  }
}
