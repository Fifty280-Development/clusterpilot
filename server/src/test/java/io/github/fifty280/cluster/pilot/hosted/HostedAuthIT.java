package io.github.fifty280.cluster.pilot.hosted;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHttpHeaders;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/**
 * REQ-001.3 / REQ-014.1 — hosted mode fails closed: every API and WebSocket
 * endpoint requires an authenticated principal established either by a Bearer
 * JWT or by the OIDC authorization-code login flow (server-side session).
 *
 * <p>The {@link MockOidcServer} supplies discovery metadata, a JWKS endpoint,
 * and just enough of the authorization-code flow to exercise a real login
 * round-trip — no test-only backdoors in the security chain.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("hosted")
class HostedAuthIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static MockOidcServer oidc;

  @DynamicPropertySource
  static void hostedProperties(DynamicPropertyRegistry registry) {
    oidc = MockOidcServer.start();
    registry.add("clusterpilot.hosted.issuer-uri", oidc::issuer);
    registry.add("clusterpilot.hosted.client-id", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.client-secret", () -> "test-secret");
    registry.add("clusterpilot.hosted.audience", () -> MockOidcServer.CLIENT_ID);
    registry.add("clusterpilot.hosted.allowed-origins", () -> "http://localhost:4200");
    // REQ-014.3 — hosted boot now requires a vault key + datasource; a test
    // key and a per-context in-memory H2 keep this hermetic.
    registry.add(
        "clusterpilot.hosted.vault.key",
        () ->
            java.util.Base64.getEncoder()
                .encodeToString("0123456789abcdef0123456789abcdef".getBytes()));
    registry.add(
        "spring.datasource.url",
        () -> "jdbc:h2:mem:hosted-auth-it-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
  }

  @AfterAll
  static void stopOidc() {
    if (oidc != null) {
      oidc.shutdown();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static HttpResponse<String> get(String uri, String bearerToken)
      throws IOException, InterruptedException {
    HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(uri));
    if (bearerToken != null) {
      request.header("Authorization", "Bearer " + bearerToken);
    }
    return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  // ------------------------------------------------------------- REQ-001.3

  @Test
  void unauthenticated_api_requests_are_denied() {
    ResponseEntity<String> contexts =
        restTemplate.getForEntity(api("/api/contexts"), String.class);
    assertThat(contexts.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

    ResponseEntity<String> me = restTemplate.getForEntity(api("/api/me"), String.class);
    assertThat(me.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
  }

  @Test
  void unauthenticated_websocket_handshake_is_denied() {
    assertThatThrownBy(() -> connectWs(null).get(10, TimeUnit.SECONDS))
        .as("unauthenticated /ws handshake must fail")
        .isInstanceOf(Exception.class);
  }

  // ------------------------------------------------------------- REQ-014.1

  @Test
  void bearer_token_authenticates_and_me_returns_principal() throws Exception {
    HttpResponse<String> me = get(api("/api/me"), oidc.bearerToken(MockOidcServer.USER_SUB));

    assertThat(me.statusCode()).isEqualTo(200);
    JsonNode body = MAPPER.readTree(me.body());
    assertThat(body.get("authenticated").asBoolean()).isTrue();
    assertThat(body.get("name").asString()).isEqualTo(MockOidcServer.USER_SUB);
  }

  @Test
  void bearer_token_grants_access_to_api_endpoints() throws Exception {
    HttpResponse<String> contexts =
        get(api("/api/contexts"), oidc.bearerToken(MockOidcServer.USER_SUB));
    assertThat(contexts.statusCode()).isEqualTo(200);
  }

  @Test
  void invalid_and_expired_tokens_are_rejected() throws Exception {
    HttpResponse<String> foreignSigned =
        get(api("/api/me"), oidc.foreignSignedToken(MockOidcServer.USER_SUB));
    assertThat(foreignSigned.statusCode()).isEqualTo(401);

    HttpResponse<String> expired =
        get(api("/api/me"), oidc.expiredToken(MockOidcServer.USER_SUB));
    assertThat(expired.statusCode()).isEqualTo(401);
  }

  @Test
  void oidc_login_flow_establishes_session_principal() throws Exception {
    // A cookie-aware, redirect-following client plays the browser through the
    // authorization-code flow: /oauth2/authorization -> issuer /authorize ->
    // /login/oauth2/code -> token exchange -> session cookie.
    HttpClient browser =
        HttpClient.newBuilder()
            .cookieHandler(new CookieManager())
            .followRedirects(HttpClient.Redirect.NORMAL)
            .build();

    browser.send(
        HttpRequest.newBuilder(URI.create(api("/oauth2/authorization/clusterpilot"))).build(),
        HttpResponse.BodyHandlers.ofString());

    HttpResponse<String> me =
        browser.send(
            HttpRequest.newBuilder(URI.create(api("/api/me"))).build(),
            HttpResponse.BodyHandlers.ofString());

    assertThat(me.statusCode())
        .as("session-cookie request after OIDC login must be authenticated")
        .isEqualTo(200);
    JsonNode body = MAPPER.readTree(me.body());
    assertThat(body.get("authenticated").asBoolean()).isTrue();
    assertThat(body.get("name").asString()).isEqualTo(MockOidcServer.USER_SUB);
  }

  @Test
  void authenticated_websocket_handshake_succeeds() throws Exception {
    WebSocketSession session =
        connectWs(oidc.bearerToken(MockOidcServer.USER_SUB)).get(10, TimeUnit.SECONDS);
    try {
      assertThat(session.isOpen()).isTrue();
      // Send a control message to prove the session is fully usable.
      session.sendMessage(
          new TextMessage("{\"type\":\"subscribe\",\"channel\":\"connection-status\"}"));
    } finally {
      session.close();
    }
  }

  private CompletableFuture<WebSocketSession> connectWs(String bearerToken) {
    HttpHeaders headers = new HttpHeaders();
    if (bearerToken != null) {
      headers.add("Authorization", "Bearer " + bearerToken);
    }
    return new StandardWebSocketClient()
        .execute(
            new TextWebSocketHandler() {},
            new WebSocketHttpHeaders(headers),
            URI.create("ws://127.0.0.1:" + port + "/ws"));
  }
}
