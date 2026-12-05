package io.github.fifty280.cluster.pilot.watch;

import io.github.fifty280.cluster.pilot.cluster.ConnectionOwnerResolver;
import io.github.fifty280.cluster.pilot.watch.WsFrames.ClientMessage;
import io.github.fifty280.cluster.pilot.watch.WsFrames.Frame;
import io.github.fifty280.cluster.pilot.watch.WsFrames.Subscription;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;
import tools.jackson.core.JacksonException;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import tools.jackson.databind.ObjectMapper;

/**
 * REQ-003.1/REQ-003.2 — the {@code /ws} endpoint's session and subscription
 * registry (ConOps §5 WatchHub).
 *
 * <ul>
 *   <li>Clients send {@code subscribe}/{@code unsubscribe} control messages
 *       naming a {@link Subscription} filter; each new subscription is gated
 *       by the {@link SubscriptionAuthorizer} and acked with a
 *       {@code subscribed} frame.
 *   <li>Producers ({@link InformerDeltaBridge}, {@code LogService}) call
 *       {@link #sendToSubscribers} — the frame is wildcard-matched against
 *       every subscription and delivered to each matching session, subject
 *       to a per-frame authorizer check.
 *   <li><b>Owner scoping (REQ-003.3).</b> Subscribers are grouped by the
 *       principal the {@link SubscriptionAuthorizer} resolves for the
 *       session. {@link #sendToSubscribers(String, Frame, String)} delivers
 *       only to the named owner's bucket, so a delta produced by one user's
 *       personal-cluster connection can never reach another user's socket —
 *       even when their contexts share a name. The two-arg form broadcasts
 *       across all owners (single-tenant producers, tests).
 *   <li>Delivery is serialized on a single fan-out thread: callers (informer
 *       and connection-lifecycle threads) must be non-blocking, so actual
 *       socket I/O never runs on them. Per-session sends are synchronized —
 *       {@link WebSocketSession} is not thread-safe.
 *   <li>{@link SubscriptionLifecycle} hooks observe first-subscriber /
 *       last-unsubscriber <i>per owner</i> per subscription key — the
 *       unsubscribe-cleanup seam the delta bridge and log streaming hang
 *       resource acquisition/release on. Two owners on the same subscription
 *       get independent producer registrations.
 *   <li>{@link ChannelSubscriptionPolicy} beans gate subscribes per channel
 *       after authorization — the WS counterpart of
 *       {@code MutationPolicyInterceptor} (REQ-102.3: the {@code exec}
 *       channel denies read-only/unlocked-protected contexts here because
 *       the HTTP interceptor cannot reach WS subscribes).
 *   <li>{@link ClientMessageHandler} beans claim non-control client
 *       messages ({@code exec-input}/{@code exec-resize}) the hub does not
 *       understand, so channel producers can receive client→server traffic
 *       without the hub knowing their semantics.
 * </ul>
 */
@Component
public class WatchHub extends TextWebSocketHandler implements DisposableBean {

  private static final Logger log = LoggerFactory.getLogger(WatchHub.class);

  /** Observer seam for subscription bookkeeping (attach/detach producers). */
  public interface SubscriptionLifecycle {
    /**
     * First session of this owner subscribed to this exact key — start
     * producing for the owner ({@code ConnectionOwnerResolver.LOCAL} in
     * single-tenant modes).
     */
    default void onFirstSubscriber(String owner, Subscription subscription) {}

    /** Last session of this owner left this exact key — release the owner's producer resources. */
    default void onLastUnsubscriber(String owner, Subscription subscription) {}
  }

  /**
   * Subscribe-time policy seam (REQ-102.3): beans of this type are consulted
   * in {@code onSubscribe} after the {@link SubscriptionAuthorizer} check and
   * the owner principal is resolved. A non-empty denial emits an {@code
   * error} frame and no subscription registers — the WS-path counterpart of
   * {@code MutationPolicyInterceptor} for channels that authorize mutations
   * (e.g. {@code exec}).
   */
  public interface ChannelSubscriptionPolicy {
    /**
     * @param owner the principal {@link SubscriptionAuthorizer#principal}
     *     resolved for the subscribing session
     * @param subscription the requested subscription (already shape-validated
     *     and authorizer-approved)
     * @return a denial message, or empty to allow the subscribe
     */
    default Optional<String> denial(String owner, Subscription subscription) {
      return Optional.empty();
    }
  }

  /**
   * Inbound client-message seam (REQ-102.2): beans of this type are consulted
   * for {@link ClientMessage}s whose {@code type} is not a built-in control
   * message ({@code subscribe}/{@code unsubscribe}) — the dispatch path for
   * channel-specific client→server traffic like {@code exec-input} and
   * {@code exec-resize}, which ExecService (IMPL-exec-service) consumes.
   *
   * <p><b>Self-validation contract.</b> A claimed message requires no prior
   * subscription, and every field on it ({@code context}, {@code namespace},
   * {@code kind}, {@code params.pod}, …) is client-supplied and unverified —
   * the hub does not check the message against the session's registered
   * subscriptions. Handlers MUST correlate each claimed message against
   * state the subscribe path already validated (e.g. ExecService's registry
   * of active execs keyed by {@code (session, context, namespace, pod)}) and
   * ignore or reject — typically by throwing {@link RuntimeException}, which
   * the hub turns into an {@code error} frame — messages naming a target the
   * session never subscribed. Delivery-scope fields in a message cannot
   * widen what the session may reach, but a handler that trusts them
   * blindly lets a same-owner session push stdin/resize into another of the
   * owner's execs.
   */
  public interface ClientMessageHandler {
    /**
     * @return {@code true} if this handler claimed the message (no
     *     {@code unknown message type} error is emitted); {@code false} to
     *     pass it to the next handler
     */
    boolean handle(WebSocketSession session, ClientMessage message);
  }

  private final ObjectMapper mapper;
  private final SubscriptionAuthorizer authorizer;
  private final List<ChannelSubscriptionPolicy> channelPolicies;
  private final ObjectProvider<ClientMessageHandler> clientMessageHandlerProvider;
  /**
   * Lazily resolved {@link ClientMessageHandler} beans. Resolution cannot
   * happen in the constructor: a handler may itself depend on this hub
   * (ExecService registers its lifecycle + sends frames through it), which
   * would be a bean-creation cycle. First non-control message resolves and
   * caches the ordered list.
   */
  private volatile List<ClientMessageHandler> clientMessageHandlers;
  private final ExecutorService fanout;

  private final Set<WebSocketSession> sessions = ConcurrentHashMap.newKeySet();
  /** subscription → owner → sessions of that owner on the subscription. */
  private final Map<Subscription, Map<String, Set<WebSocketSession>>> subscribers =
      new ConcurrentHashMap<>();
  private final Map<String, Set<Subscription>> bySession = new ConcurrentHashMap<>();
  private final List<SubscriptionLifecycle> lifecycleHooks =
      new CopyOnWriteArrayList<>();
  private final Object subscriptionLock = new Object();

  public WatchHub(
      SubscriptionAuthorizer authorizer,
      ObjectProvider<ChannelSubscriptionPolicy> channelPolicies,
      ObjectProvider<ClientMessageHandler> clientMessageHandlers) {
    this.mapper = KubeJson.MAPPER;
    this.authorizer = authorizer;
    this.channelPolicies = channelPolicies.orderedStream().toList();
    this.clientMessageHandlerProvider = clientMessageHandlers;
    this.fanout =
        Executors.newSingleThreadExecutor(
            runnable -> {
              Thread t = new Thread(runnable, "clusterpilot-ws-fanout");
              t.setDaemon(true);
              return t;
            });
  }

  /** Registers a producer-side observer (delta bridge, log streaming). */
  public void addSubscriptionLifecycle(SubscriptionLifecycle hook) {
    lifecycleHooks.add(hook);
  }

  // ---- producer fan-out -----------------------------------------------------

  /**
   * Broadcast form: delivers {@code frame} to every session whose
   * subscription matches it, across all owners. Producers feeding
   * owner-specific data (per-user informer deltas, log streams, connection
   * events) must use {@link #sendToSubscribers(String, Frame, String)}
   * instead so frames stay inside the producing owner's bucket.
   * {@code channel} must equal {@link Frame#channel()} — it is the dispatch
   * key documented for producers. Non-blocking: I/O runs on the fan-out
   * thread in enqueue order.
   */
  public void sendToSubscribers(String channel, Frame frame) {
    sendToSubscribers(channel, frame, null);
  }

  /**
   * Owner-scoped form: delivers {@code frame} only to sessions of
   * {@code owner} whose subscription matches it (REQ-003.3). A {@code null}
   * owner broadcasts across all owners.
   */
  public void sendToSubscribers(String channel, Frame frame, String owner) {
    for (Map.Entry<Subscription, Map<String, Set<WebSocketSession>>> entry
        : subscribers.entrySet()) {
      Subscription subscription = entry.getKey();
      if (!channel.equals(subscription.channel()) || !subscription.matches(frame)) {
        continue;
      }
      if (owner == null) {
        for (Set<WebSocketSession> ownerSessions : entry.getValue().values()) {
          for (WebSocketSession session : ownerSessions) {
            fanout.execute(() -> deliver(session, subscription, frame));
          }
        }
      } else {
        for (WebSocketSession session :
            entry.getValue().getOrDefault(owner, Set.of())) {
          fanout.execute(() -> deliver(session, subscription, frame));
        }
      }
    }
  }

  private void deliver(WebSocketSession session, Subscription subscription, Frame frame) {
    try {
      if (!session.isOpen()
          || !authorizer.authorizeDelivery(session, subscription, frame)) {
        return;
      }
      send(session, frame);
    } catch (RuntimeException e) {
      log.warn("frame delivery to session {} failed", session.getId(), e);
    }
  }

  // ---- websocket lifecycle --------------------------------------------------

  @Override
  public void afterConnectionEstablished(WebSocketSession session) {
    sessions.add(session);
    log.debug("ws session {} established", session.getId());
  }

  @Override
  protected void handleTextMessage(WebSocketSession session, TextMessage message) {
    ClientMessage control;
    try {
      control = mapper.readValue(message.getPayload(), ClientMessage.class);
    } catch (JacksonException e) {
      emit(session, WsFrames.error("malformed message: " + e.getMessage()));
      return;
    }
    if (control == null || control.type() == null) {
      emit(session, WsFrames.error("message type is required"));
      return;
    }
    switch (control.type()) {
      case WsFrames.MSG_SUBSCRIBE ->
          onSubscribe(session, normalizePodChannel(control.toSubscription()));
      case WsFrames.MSG_UNSUBSCRIBE ->
          onUnsubscribe(session, normalizePodChannel(control.toSubscription()));
      default -> {
        if (!dispatchClientMessage(session, control)) {
          emit(session, WsFrames.error("unknown message type: " + control.type()));
        }
      }
    }
  }

  /**
   * Offers a non-control client message to every {@link ClientMessageHandler}
   * bean in order; the first claim wins. A throwing handler denies the
   * message (error frame) rather than letting it ride — fail closed, same
   * posture as the policy seam.
   *
   * @return {@code true} when a handler claimed the message
   */
  private boolean dispatchClientMessage(WebSocketSession session, ClientMessage message) {
    for (ClientMessageHandler handler : clientMessageHandlers()) {
      try {
        if (handler.handle(session, message)) {
          return true;
        }
      } catch (RuntimeException e) {
        log.warn("client message handler failed for {}", message.type(), e);
        // Static message: the handler's exception text can carry internals
        // (k8s client errors, NPE detail) — the warn log above keeps it.
        emit(session, WsFrames.error("client message rejected"));
        return true;
      }
    }
    return false;
  }

  private List<ClientMessageHandler> clientMessageHandlers() {
    List<ClientMessageHandler> resolved = clientMessageHandlers;
    if (resolved == null) {
      resolved = clientMessageHandlerProvider.orderedStream().toList();
      clientMessageHandlers = resolved;
    }
    return resolved;
  }

  private void onSubscribe(WebSocketSession session, Subscription subscription) {
    String rejection = validate(subscription);
    if (rejection == null
        && !authorizer.authorizeSubscribe(session, subscription)) {
      rejection = "subscription denied";
    }
    if (rejection != null) {
      emit(session, WsFrames.error(rejection));
      return;
    }
    String owner = authorizer.principal(session);
    if (owner == null) {
      // Fail closed: a session whose principal cannot be resolved lands in
      // no owner bucket — rather than risk mis-grouping, deny the subscribe.
      emit(session, WsFrames.error("subscription denied"));
      return;
    }
    // Channel-level policy gates (e.g. exec's mutation policy, REQ-102.3) —
    // the WS counterpart of MutationPolicyInterceptor. A denial emits the
    // error frame and no subscription registers; a throwing policy fails
    // closed.
    for (ChannelSubscriptionPolicy policy : channelPolicies) {
      String denial;
      try {
        denial = policy.denial(owner, subscription).orElse(null);
      } catch (RuntimeException e) {
        log.warn("channel subscription policy failed for {}", subscription, e);
        denial = "subscription denied";
      }
      if (denial != null) {
        emit(session, WsFrames.error(denial));
        return;
      }
    }
    synchronized (subscriptionLock) {
      if (!session.isOpen()) {
        return;
      }
      // Reap members whose transport already closed but whose close
      // bookkeeping hasn't run yet: left in the bucket they would suppress
      // the first-subscriber kickoff below, and their later removal would
      // land on a non-empty set so their producer is never released.
      Set<WebSocketSession> existing =
          subscribers
              .computeIfAbsent(subscription, k -> new ConcurrentHashMap<>())
              .computeIfAbsent(owner, k -> ConcurrentHashMap.newKeySet());
      for (WebSocketSession member : existing) {
        if (!member.isOpen()) {
          removeSubscription(member, subscription);
        }
      }
      // Reaping can empty (and drop) the owner bucket — re-resolve it.
      Set<WebSocketSession> set =
          subscribers
              .computeIfAbsent(subscription, k -> new ConcurrentHashMap<>())
              .computeIfAbsent(owner, k -> ConcurrentHashMap.newKeySet());
      if (!set.add(session)) {
        emit(session, WsFrames.subscribed(subscription)); // re-ack, idempotent
        return;
      }
      bySession
          .computeIfAbsent(session.getId(), k -> ConcurrentHashMap.newKeySet())
          .add(subscription);
      // Ack before first-subscriber kickoff: both the ack and any frames a
      // producer emits are enqueued on the single fanout thread, so acking
      // first here guarantees the client never sees stream frames ahead of
      // the subscribe ack.
      emit(session, WsFrames.subscribed(subscription));
      if (set.size() == 1) {
        fireFirstSubscriber(owner, subscription);
      }
    }
  }

  private void onUnsubscribe(WebSocketSession session, Subscription subscription) {
    removeSubscription(session, subscription);
  }

  @Override
  public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
    sessions.remove(session);
    Set<Subscription> subscriptions = bySession.remove(session.getId());
    if (subscriptions != null) {
      for (Subscription subscription : subscriptions) {
        removeSubscription(session, subscription);
      }
    }
    log.debug("ws session {} closed ({})", session.getId(), status);
  }

  @Override
  public void handleTransportError(WebSocketSession session, Throwable exception) {
    log.debug("ws session {} transport error", session.getId(), exception);
  }

  private void removeSubscription(WebSocketSession session, Subscription subscription) {
    String owner = authorizer.principal(session);
    synchronized (subscriptionLock) {
      Map<String, Set<WebSocketSession>> byOwner = subscribers.get(subscription);
      if (byOwner == null) {
        return;
      }
      // The session's bucket is normally its owner's; scan the map as a
      // fallback in case the principal can no longer be resolved (e.g. a
      // session attribute disappeared before close).
      String bucket = owner;
      if (bucket == null || !byOwner.getOrDefault(bucket, Set.of()).contains(session)) {
        bucket = null;
        for (Map.Entry<String, Set<WebSocketSession>> e : byOwner.entrySet()) {
          if (e.getValue().contains(session)) {
            bucket = e.getKey();
            break;
          }
        }
        if (bucket == null) {
          return;
        }
      }
      Set<WebSocketSession> set = byOwner.get(bucket);
      if (!set.remove(session)) {
        return;
      }
      Set<Subscription> mine = bySession.get(session.getId());
      if (mine != null) {
        mine.remove(subscription);
        if (mine.isEmpty()) {
          bySession.remove(session.getId());
        }
      }
      if (set.isEmpty()) {
        byOwner.remove(bucket, set);
        fireLastUnsubscriber(bucket, subscription);
      }
      if (byOwner.isEmpty()) {
        subscribers.remove(subscription, byOwner);
      }
    }
  }

  // ---- helpers ---------------------------------------------------------------

  /**
   * REQ-102.2/REQ-903.1 per-pod routing: an exec or attach subscription
   * names its pod in {@code params.pod} (the wire contract), but {@link
   * Subscription#matches} filters on {@code kind} — the field {@link
   * WsFrames#exec}/{@link WsFrames#attach} carry the pod in. Copying the
   * pod into {@code kind} before validation makes the registered key route
   * per-pod; left unset, {@code kind == null} would wildcard-match every
   * exec/attach frame in the namespace, cross-delivering one owner's pod-A
   * and pod-B streams. Applied on unsubscribe too so the key lookup finds
   * the normalized registration. A non-null client {@code kind} is left
   * as-is for {@link #validate} to accept or reject.
   */
  private static Subscription normalizePodChannel(Subscription sub) {
    boolean podChannel =
        WsFrames.CHANNEL_EXEC.equals(sub.channel())
            || WsFrames.CHANNEL_ATTACH.equals(sub.channel());
    if (!podChannel || sub.kind() != null) {
      return sub;
    }
    Object pod = sub.params() == null ? null : sub.params().get("pod");
    if (pod instanceof String podName && !podName.isBlank()) {
      return new Subscription(
          sub.channel(), sub.context(), sub.namespace(), podName, sub.params());
    }
    return sub; // no usable pod — validate() rejects the subscription
  }

  /** Channel/filter validation; returns the rejection message or null. */
  private static String validate(Subscription sub) {
    if (sub.channel() == null || sub.channel().isBlank()) {
      return "channel is required";
    }
    return switch (sub.channel()) {
      case WsFrames.CHANNEL_RESOURCES -> {
        if (sub.context() == null) {
          yield "context is required for the resources channel";
        }
        if (sub.kind() == null) {
          yield "kind is required for the resources channel";
        }
        yield null;
      }
      case WsFrames.CHANNEL_LOGS -> sub.context() == null
          ? "context is required for the logs channel"
          : null;
      case WsFrames.CHANNEL_EXEC, WsFrames.CHANNEL_ATTACH -> {
        // REQ-102.2/REQ-903.1 — exec and attach subscriptions name the
        // target pod in params ({container} optional, defaulting to the
        // pod's first container).
        if (sub.context() == null) {
          yield "context is required for the " + sub.channel() + " channel";
        }
        if (sub.namespace() == null) {
          yield "namespace is required for the " + sub.channel() + " channel";
        }
        Object pod = sub.params() == null ? null : sub.params().get("pod");
        if (!(pod instanceof String podName) || podName.isBlank()) {
          yield "params.pod is required for the " + sub.channel() + " channel";
        }
        // kind is the per-pod routing key (normalizePodChannel defaults it
        // to params.pod) — a client-supplied kind may only restate the pod.
        if (sub.kind() != null && !podName.equals(sub.kind())) {
          yield "kind must equal params.pod for the " + sub.channel() + " channel";
        }
        yield null;
      }
      case WsFrames.CHANNEL_CONNECTION_STATUS -> null;
      default -> "unknown channel: " + sub.channel();
    };
  }

  private void fireFirstSubscriber(String owner, Subscription subscription) {
    for (SubscriptionLifecycle hook : lifecycleHooks) {
      try {
        hook.onFirstSubscriber(owner, subscription);
      } catch (RuntimeException e) {
        log.warn("first-subscriber hook failed for {}", subscription, e);
      }
    }
  }

  private void fireLastUnsubscriber(String owner, Subscription subscription) {
    for (SubscriptionLifecycle hook : lifecycleHooks) {
      try {
        hook.onLastUnsubscriber(owner, subscription);
      } catch (RuntimeException e) {
        log.warn("last-unsubscriber hook failed for {}", subscription, e);
      }
    }
  }

  /** Enqueue a frame to one session (acks, errors) preserving send order. */
  private void emit(WebSocketSession session, Frame frame) {
    fanout.execute(() -> {
      try {
        if (session.isOpen()) {
          send(session, frame);
        }
      } catch (RuntimeException e) {
        log.debug("emit to session {} failed", session.getId(), e);
      }
    });
  }

  private void send(WebSocketSession session, Frame frame) {
    try {
      String json = mapper.writeValueAsString(frame);
      synchronized (session) {
        session.sendMessage(new TextMessage(json));
      }
    } catch (IOException e) {
      log.debug("send to session {} failed: {}", session.getId(), e.toString());
      try {
        session.close(CloseStatus.SERVER_ERROR);
      } catch (IOException ignored) {
        // close is best-effort; afterConnectionClosed cleans up regardless
      }
    }
  }

  /** Number of live subscription keys — test/diagnostic surface. */
  public int subscriptionCount() {
    return subscribers.size();
  }

  /**
   * The subscriptions a session currently holds (snapshot — may be empty).
   * Read side of the {@code bySession} bookkeeping for {@link
   * ClientMessageHandler}s correlating inbound messages against
   * subscribe-path-validated state (REQ-102.1: ExecService scopes
   * stdin/resize to execs the sending session itself subscribed).
   */
  public Set<Subscription> subscriptionsOf(WebSocketSession session) {
    Set<Subscription> subs = bySession.get(session.getId());
    return subs == null ? Set.of() : Set.copyOf(subs);
  }

  @Override
  public void destroy() {
    fanout.shutdownNow();
    for (WebSocketSession session : sessions) {
      try {
        session.close(CloseStatus.GOING_AWAY);
      } catch (IOException ignored) {
        // shutdown — best effort
      }
    }
  }
}
