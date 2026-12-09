package io.github.fifty280.cluster.pilot.cluster;

import io.github.fifty280.cluster.pilot.cluster.model.ClusterConnection;
import io.github.fifty280.cluster.pilot.cluster.model.ClusterConnection.Status;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectionEvent;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import io.fabric8.kubernetes.client.internal.KubeConfigUtils;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * REQ-002.2/REQ-002.4 — lifecycle owner for per-context cluster connections
 * (ConOps §5 {@code ClusterConnectionManager}).
 *
 * <ul>
 *   <li>{@link #connect} resolves kubeconfig material through the injected
 *       {@link CredentialSource} (filesystem, vault, admin registry — all
 *       identical to this class, REQ-002.5), builds one
 *       {@link KubernetesClient}, and starts a {@link ClusterSession} with a
 *       periodic health check.
 *   <li>Health-check failure → status {@code DISCONNECTED} then
 *       {@code RECONNECTING}, exponential-backoff retries, and on recovery the
 *       session's informers are re-established (resync) before publishing
 *       {@code CONNECTED}.
 *   <li>{@link #disconnect} cancels any pending reconnect and closes the
 *       session's informers and client.
 *   <li>Status transitions are published to {@link #addConnectionListener}
 *       subscribers as {@link ConnectionEvent}s (WebSocket fan-out lands in
 *       IMPL-websocket-plumbing).
 * </ul>
 *
 * <p><b>Principal scoping (REQ-014.6).</b> {@code connections} is keyed by
 * {@code (owner, context)}: two principals may hold same-named contexts —
 * personal vault entries or shared clusters — that resolve to different
 * kubeconfigs, so a context name alone is not a unique key. The owner of a
 * request-thread call comes from the injected
 * {@link ConnectionOwnerResolver} (a single synthetic identity under local
 * mode); callers with no SecurityContext — WS fan-out and informer threads —
 * use {@link #session(String, String)} with the owner captured at subscribe
 * time. This makes cross-user session adoption impossible: a second
 * principal calling {@link #connect} on an already-managed name gets its own
 * connection (or {@link UnknownContextException} when its credential source
 * has no such context), and {@link #disconnect} can only reach the caller's
 * own session. {@link ConnectionEvent}s carry the owner so listeners can
 * scope reads and fan-out the same way.
 */
@Component
public class ClusterConnectionManager implements DisposableBean {

  private static final Logger log = LoggerFactory.getLogger(ClusterConnectionManager.class);
  /** Bounded retries of the connect-path probe — see {@link #probeInitial}. */
  private static final int CONNECT_PROBE_ATTEMPTS = 15;
  private static final Duration CONNECT_PROBE_DELAY = Duration.ofMillis(250);

  /** Map key: the principal that owns the connection plus the context name. */
  private record ConnectionKey(String owner, String context) {}

  private final CredentialSource credentialSource;
  private final ConnectionOwnerResolver ownerResolver;
  private final Duration healthCheckInterval;
  private final Duration reconnectInitialDelay;
  private final Duration reconnectMaxDelay;
  private final ScheduledExecutorService scheduler;
  private final Map<ConnectionKey, ManagedConnection> connections = new ConcurrentHashMap<>();
  private final List<Consumer<ConnectionEvent>> listeners = new CopyOnWriteArrayList<>();

  /** Spring ctor — timings come from {@code clusterpilot.cluster.*} properties. */
  @Autowired
  public ClusterConnectionManager(
      CredentialSource credentialSource,
      ConnectionOwnerResolver ownerResolver,
      @Value("${clusterpilot.cluster.health-check-interval:2s}") Duration healthCheckInterval,
      @Value("${clusterpilot.cluster.reconnect-initial-delay:500ms}")
          Duration reconnectInitialDelay,
      @Value("${clusterpilot.cluster.reconnect-max-delay:30s}") Duration reconnectMaxDelay) {
    this(credentialSource, ownerResolver, healthCheckInterval, reconnectInitialDelay,
        reconnectMaxDelay, defaultScheduler());
  }

  /** Test ctor — timings only, single-tenant owner. */
  ClusterConnectionManager(
      CredentialSource credentialSource,
      Duration healthCheckInterval,
      Duration reconnectInitialDelay,
      Duration reconnectMaxDelay) {
    this(credentialSource, () -> ConnectionOwnerResolver.LOCAL, healthCheckInterval,
        reconnectInitialDelay, reconnectMaxDelay, defaultScheduler());
  }

  /** Test ctor — explicit scheduler and timings, single-tenant owner. */
  ClusterConnectionManager(
      CredentialSource credentialSource,
      Duration healthCheckInterval,
      Duration reconnectInitialDelay,
      Duration reconnectMaxDelay,
      ScheduledExecutorService scheduler) {
    this(credentialSource, () -> ConnectionOwnerResolver.LOCAL, healthCheckInterval,
        reconnectInitialDelay, reconnectMaxDelay, scheduler);
  }

  /** Test ctor — explicit scheduler, timings, and owner resolver. */
  ClusterConnectionManager(
      CredentialSource credentialSource,
      ConnectionOwnerResolver ownerResolver,
      Duration healthCheckInterval,
      Duration reconnectInitialDelay,
      Duration reconnectMaxDelay,
      ScheduledExecutorService scheduler) {
    this.credentialSource = credentialSource;
    this.ownerResolver = ownerResolver;
    this.healthCheckInterval = healthCheckInterval;
    this.reconnectInitialDelay = reconnectInitialDelay;
    this.reconnectMaxDelay = reconnectMaxDelay;
    this.scheduler = scheduler;
  }

  private static ScheduledExecutorService defaultScheduler() {
    AtomicInteger seq = new AtomicInteger();
    ThreadFactory daemon =
        runnable -> {
          Thread t = new Thread(runnable, "clusterpilot-cluster-" + seq.incrementAndGet());
          t.setDaemon(true);
          return t;
        };
    return Executors.newScheduledThreadPool(2, daemon);
  }

  /** Currently managed connections (connected or reconnecting) owned by the caller. */
  public List<ClusterConnection> connections() {
    String owner = ownerResolver.current();
    return connections.entrySet().stream()
        .filter(e -> e.getKey().owner().equals(owner))
        .map(e -> e.getValue().dto())
        .sorted(Comparator.comparing(ClusterConnection::context))
        .toList();
  }

  /**
   * The live session for a context owned by the calling thread's principal.
   * Request-thread callers only — off-thread consumers (WS fan-out, informer
   * callbacks) must use {@link #session(String, String)} with the owner they
   * captured at subscribe time.
   */
  public Optional<ClusterSession> session(String context) {
    return session(ownerResolver.current(), context);
  }

  /** The live session for an {@code (owner, context)} pair, if managed. */
  public Optional<ClusterSession> session(String owner, String context) {
    ManagedConnection conn = connections.get(new ConnectionKey(owner, context));
    return conn == null ? Optional.empty() : Optional.ofNullable(conn.session);
  }

  /**
   * Subscribes to connection status transitions (REQ-002.4). Listeners run on
   * the lifecycle thread that performed the transition, inside the connection
   * monitor — they must be fast and non-blocking (WebSocket fan-out in
   * IMPL-websocket-plumbing should hand off to its own dispatcher rather than
   * doing I/O here).
   *
   * @return detach handle — run it to remove this listener (idempotent)
   */
  public Runnable addConnectionListener(Consumer<ConnectionEvent> listener) {
    listeners.add(listener);
    return () -> listeners.remove(listener);
  }

  /**
   * Connects a context for the calling thread's principal. Idempotent per
   * {@code (owner, context)}: an already-managed pair returns its current DTO
   * (updating {@code protection} if a different value is given). Another
   * principal's same-named connection is never returned — this call resolves
   * kubeconfig material against the caller's credential source instead.
   *
   * @throws UnknownContextException the credential source has no kubeconfig
   *     material for the context
   * @throws ClusterUnreachableException the API server did not answer the
   *     initial connectivity probe
   */
  public ClusterConnection connect(ConnectRequest request) {
    String context = requireContext(request);
    String owner = ownerResolver.current();
    ConnectionKey key = new ConnectionKey(owner, context);
    synchronized (connections) {
      ManagedConnection existing = connections.get(key);
      if (existing != null) {
        synchronized (existing) {
          // Only an explicitly declared flag updates protection — an absent
          // one must not silently reset a READ_ONLY/PROTECTED session to
          // OPEN on idempotent reconnect (FIX-review-mutation-policy I1).
          if (request.protection() != null) {
            existing.protection = request.protection();
            if (existing.session != null) {
              existing.session.protection(existing.protection);
            }
          }
          return existing.dto();
        }
      }

      byte[] kubeconfig =
          credentialSource
              .kubeconfig(context)
              .orElseThrow(() -> new UnknownContextException(context));

      ProtectionState protection = request.protectionOrDefault();
      KubernetesClient client = buildClient(context, kubeconfig);
      ClusterSession session = new ClusterSession(context, protection, client);
      ManagedConnection conn =
          new ManagedConnection(key, protection, kubeconfig, session);

      if (!probeInitial(session)) {
        session.close();
        throw new ClusterUnreachableException(context);
      }

      connections.put(key, conn);
      session.startHealthCheck(
          scheduler, healthCheckInterval, () -> onConnectionLost(conn));
      synchronized (conn) {
        // disconnect() removes + mutates under the conn monitor, so this
        // registration check is atomic with the transition below: CONNECTED
        // can never be published for a connection that is already unmapped.
        if (connections.get(key) != conn) {
          // A concurrent disconnect() already removed and closed this
          // connection — report its real (DISCONNECTED) state instead of
          // resurrecting it.
          session.close();
          return conn.dto();
        }
        transition(conn, Status.CONNECTED, "connected");
      }
      return conn.dto();
    }
  }

  /**
   * Disconnects a context owned by the calling thread's principal: cancels
   * pending reconnect attempts, closes informers and the client, removes the
   * connection, publishes {@code DISCONNECTED}. Another principal's
   * same-named connection is untouched.
   *
   * @throws UnknownConnectionException the caller has no managed connection
   *     for the context
   */
  public void disconnect(String context) {
    String owner = ownerResolver.current();
    disconnect(owner, context);
  }

  /**
   * Disconnects an {@code (owner, context)} pair — the explicit-owner form
   * for off-thread callers.
   *
   * @throws UnknownConnectionException no managed connection for the pair
   */
  public void disconnect(String owner, String context) {
    ConnectionKey key = new ConnectionKey(owner, context);
    ManagedConnection conn = connections.get(key);
    if (conn == null) {
      throw new UnknownConnectionException(context);
    }
    synchronized (conn) {
      // Removal runs under the conn monitor so connect()'s registration
      // check + CONNECTED transition are atomic with respect to it.
      if (!connections.remove(key, conn)) {
        throw new UnknownConnectionException(context);
      }
      conn.status = Status.DISCONNECTED;
      if (conn.reconnectFuture != null) {
        conn.reconnectFuture.cancel(false);
      }
      conn.session.close();
    }
    publish(
        new ConnectionEvent(
            owner, context, Status.DISCONNECTED, "disconnected", Instant.now()));
  }

  // ---- reconnect machinery -------------------------------------------------

  private void onConnectionLost(ManagedConnection conn) {
    synchronized (conn) {
      if (conn.status != Status.CONNECTED) {
        return;
      }
      conn.session.stopHealthCheck();
      transition(conn, Status.DISCONNECTED, "lost contact with API server");
      transition(conn, Status.RECONNECTING, "retrying with backoff");
      scheduleReconnect(conn, reconnectInitialDelay);
    }
  }

  /**
   * Bounded retry of the connectivity probe on the connect path — a
   * momentarily starved API (busy control plane, slow CI runner) should not
   * hard-fail a deliberate connect. Refused endpoints fail each probe in
   * milliseconds, so dead clusters still fail fast; only stalls wait out
   * the retries. The periodic health check keeps the single-shot probe —
   * it is the failure detector and must stay fast.
   */
  private boolean probeInitial(ClusterSession session) {
    for (int attempt = 0; attempt < CONNECT_PROBE_ATTEMPTS; attempt++) {
      if (session.probe()) {
        return true;
      }
      if (attempt + 1 < CONNECT_PROBE_ATTEMPTS) {
        try {
          Thread.sleep(CONNECT_PROBE_DELAY.toMillis());
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
    }
    return false;
  }

  private void scheduleReconnect(ManagedConnection conn, Duration delay) {
    conn.reconnectFuture =
        scheduler.schedule(
            () -> attemptReconnect(conn, delay), delay.toMillis(), TimeUnit.MILLISECONDS);
  }

  private void attemptReconnect(ManagedConnection conn, Duration delay) {
    synchronized (conn) {
      if (conn.status != Status.RECONNECTING) {
        return;
      }
    }
    KubernetesClient candidate = null;
    try {
      candidate = buildClient(conn.key.context(), conn.kubeconfig);
      if (ClusterSession.probe(candidate)) {
        synchronized (conn) {
          if (conn.status != Status.RECONNECTING) {
            candidate.close();
            return;
          }
          conn.session.attachClient(candidate);
          candidate = null; // the session owns the client now
          conn.session.startHealthCheck(
              scheduler, healthCheckInterval, () -> onConnectionLost(conn));
          transition(conn, Status.CONNECTED, "connection re-established");
        }
      } else {
        candidate.close();
        retryLater(conn, delay);
      }
    } catch (RuntimeException e) {
      // An unexpected failure (client build, attach, health-check start) must
      // not propagate out of the scheduled task — that would kill the retry
      // chain and wedge the connection in RECONNECTING with no further events.
      log.warn("reconnect attempt to {} failed; retrying", conn.key.context(), e);
      if (candidate != null) {
        candidate.close();
      }
      retryLater(conn, delay);
    }
  }

  private void retryLater(ManagedConnection conn, Duration delay) {
    synchronized (conn) {
      if (conn.status == Status.RECONNECTING) {
        Duration next = delay.multipliedBy(2).compareTo(reconnectMaxDelay) > 0
            ? reconnectMaxDelay
            : delay.multipliedBy(2);
        log.debug("reconnect to {} failed; retrying in {}", conn.key.context(), next);
        scheduleReconnect(conn, next);
      }
    }
  }

  // ---- internals -----------------------------------------------------------

  private KubernetesClient buildClient(String context, byte[] kubeconfig) {
    // Equivalent to Config.fromKubeconfig(context, file) without a file:
    // parse + merge with context selection (no post-auto-configure).
    Config config = Config.empty();
    KubeConfigUtils.merge(
        config,
        context,
        KubeConfigUtils.parseConfigFromString(new String(kubeconfig, StandardCharsets.UTF_8)));
    if (config.getRequestTimeout() == null || config.getRequestTimeout() <= 10_000) {
      config.setRequestTimeout(60_000);
    }
    config.setMaxConcurrentRequests(128);
    config.setMaxConcurrentRequestsPerHost(64);
    config.setRequestRetryBackoffLimit(10);
    config.setRequestRetryBackoffInterval(200);
    return new KubernetesClientBuilder().withConfig(config).build();
  }

  private void transition(ManagedConnection conn, Status status, String detail) {
    conn.status = status;
    publish(
        new ConnectionEvent(
            conn.key.owner(), conn.key.context(), status, detail, Instant.now()));
    log.info("cluster {}/{} -> {} ({})", conn.key.owner(), conn.key.context(), status, detail);
  }

  private void publish(ConnectionEvent event) {
    for (Consumer<ConnectionEvent> listener : listeners) {
      try {
        listener.accept(event);
      } catch (RuntimeException e) {
        log.warn("connection listener failed for {}", event, e);
      }
    }
  }

  private static String requireContext(ConnectRequest request) {
    if (request == null || request.context() == null || request.context().isBlank()) {
      throw new IllegalArgumentException("connect request requires a context");
    }
    return request.context();
  }

  @Override
  public void destroy() {
    scheduler.shutdownNow();
    for (ManagedConnection conn : connections.values()) {
      conn.session.close();
    }
    connections.clear();
  }

  /** The credential source has no kubeconfig material for the context. */
  public static class UnknownContextException extends RuntimeException {
    public UnknownContextException(String context) {
      super("unknown context: " + context);
    }
  }

  /** The API server did not answer the initial connectivity probe. */
  public static class ClusterUnreachableException extends RuntimeException {
    public ClusterUnreachableException(String context) {
      super("cluster unreachable for context: " + context);
    }
  }

  /** No managed connection exists for the context. */
  public static class UnknownConnectionException extends RuntimeException {
    private final String context;

    public UnknownConnectionException(String context) {
      super("no connection for context: " + context);
      this.context = context;
    }

    /** The context that has no managed connection. */
    public String context() {
      return context;
    }
  }

  private static final class ManagedConnection {
    final ConnectionKey key;
    volatile ProtectionState protection;
    final byte[] kubeconfig;
    final ClusterSession session;
    volatile Status status = Status.DISCONNECTED;
    volatile ScheduledFuture<?> reconnectFuture;

    ManagedConnection(
        ConnectionKey key, ProtectionState protection, byte[] kubeconfig, ClusterSession session) {
      this.key = key;
      this.protection = protection;
      this.kubeconfig = kubeconfig;
      this.session = session;
    }

    ClusterConnection dto() {
      return new ClusterConnection(key.context(), key.context(), status, protection);
    }
  }
}
