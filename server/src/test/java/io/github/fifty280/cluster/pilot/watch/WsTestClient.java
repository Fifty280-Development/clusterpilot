package io.github.fifty280.cluster.pilot.watch;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.timeout;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.springframework.http.HttpHeaders;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/**
 * Minimal WS test client for `/ws` integration tests: queues every inbound
 * frame as a {@link JsonNode} and exposes polling helpers. Shared by channel
 * ITs (WatchHubIT pattern lifted here so new channel tests reuse it).
 */
public final class WsTestClient {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final WebSocketSession session;
  private final BlockingQueue<JsonNode> frames;
  private final Deque<JsonNode> releasedFrames = new ArrayDeque<>();

  private WsTestClient(WebSocketSession session, BlockingQueue<JsonNode> frames) {
    this.session = session;
    this.frames = frames;
  }

  public static WsTestClient connect(int port) {
    return connect(port, null);
  }

  /** Connects with an {@code Authorization: Bearer} handshake header (hosted-mode tests). */
  public static WsTestClient connect(int port, String bearerToken) {
    try {
      BlockingQueue<JsonNode> frames = new LinkedBlockingQueue<>();
      TextWebSocketHandler handler =
          new TextWebSocketHandler() {
            @Override
            protected void handleTextMessage(WebSocketSession s, TextMessage message)
                throws IOException {
              frames.add(MAPPER.readTree(message.getPayload()));
            }
          };
      HttpHeaders headers = new HttpHeaders();
      if (bearerToken != null) {
        headers.add("Authorization", "Bearer " + bearerToken);
      }
      WebSocketSession session =
          new StandardWebSocketClient()
              .execute(
                  handler,
                  new WebSocketHttpHeaders(headers),
                  URI.create("ws://127.0.0.1:" + port + "/ws"))
              .get(10, TimeUnit.SECONDS);
      return new WsTestClient(session, frames);
    } catch (Exception e) {
      throw new AssertionError("WS connect failed", e);
    }
  }

  public void send(String json) throws IOException {
    session.sendMessage(new TextMessage(json));
  }

  public JsonNode pollFrame(Duration timeout) {
    try {
      JsonNode released = releasedFrames.poll();
      if (released != null) {
        return released;
      }
      return frames.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("interrupted waiting for frame");
    }
  }

  /**
   * Push a consumed-but-unwanted frame back so the next {@link #pollFrame}
   * returns it ahead of anything still queued — for consumers that peeked at
   * a frame belonging to a later assertion.
   */
  public void releaseFrame(JsonNode frame) {
    releasedFrames.addLast(frame);
  }

  public JsonNode nextFrame(String description) {
    JsonNode frame = pollFrame(timeout(Duration.ofSeconds(10)));
    if (frame == null) {
      throw new AssertionError("timed out waiting for frame: " + description);
    }
    return frame;
  }

  /** Poll until a frame of the given type arrives (skipping others). */
  public JsonNode nextFrameOfType(String type) {
    long deadline = System.nanoTime() + timeout(Duration.ofSeconds(10)).toNanos();
    while (System.nanoTime() < deadline) {
      JsonNode frame = pollFrame(Duration.ofMillis(200));
      if (frame != null && type.equals(frame.path("type").asString())) {
        return frame;
      }
    }
    throw new AssertionError("timed out waiting for frame of type " + type);
  }

  public void close() throws IOException {
    if (session.isOpen()) {
      session.close();
    }
  }
}
