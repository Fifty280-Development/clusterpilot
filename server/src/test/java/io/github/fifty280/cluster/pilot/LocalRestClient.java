package io.github.fifty280.cluster.pilot;

import java.net.URI;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestClient;

/**
 * Thin {@code RestClient}-backed replacement for the removed {@code
 * TestRestTemplate}: preserves the {@code getForEntity}/{@code
 * postForEntity}/{@code exchange} call shape so test call sites are
 * unchanged. Uses {@code exchange()} rather than {@code retrieve()} so error
 * statuses come back as {@link ResponseEntity}s instead of throwing —
 * matching {@code TestRestTemplate} semantics.
 */
public final class LocalRestClient {

  private final org.springframework.core.env.Environment environment;
  private volatile RestClient client;

  LocalRestClient(org.springframework.core.env.Environment environment) {
    this.environment = environment;
  }

  // local.server.port is not in the Environment until the web server has
  // started during context refresh — resolve the root URI on first use.
  private RestClient client() {
    RestClient c = client;
    if (c == null) {
      c = RestClient.create("http://localhost:" + environment.getProperty("local.server.port"));
      client = c;
    }
    return c;
  }

  public <T> ResponseEntity<T> getForEntity(String url, Class<T> type) {
    return client().get().uri(url).exchange((req, resp) -> entity(resp, type));
  }

  public <T> ResponseEntity<T> getForEntity(URI url, Class<T> type) {
    return client().get().uri(url).exchange((req, resp) -> entity(resp, type));
  }

  public <T> ResponseEntity<T> postForEntity(String url, Object body, Class<T> type) {
    RestClient.RequestBodySpec spec = client().post().uri(url);
    if (body instanceof HttpEntity<?> entity) {
      spec.headers(headers -> headers.putAll(entity.getHeaders()));
      body = entity.getBody();
    }
    if (body != null) {
      spec.body(body);
    }
    return spec.exchange((req, resp) -> entity(resp, type));
  }

  public <T> ResponseEntity<T> exchange(
      String url, HttpMethod method, HttpEntity<?> entity, Class<T> type) {
    return doExchange(
        url,
        method,
        entity,
        (req, resp) ->
            new ResponseEntity<>(
                resp.bodyTo(type), resp.getHeaders(), resp.getStatusCode()));
  }

  public <T> ResponseEntity<T> exchange(
      String url,
      HttpMethod method,
      HttpEntity<?> entity,
      ParameterizedTypeReference<T> type) {
    return doExchange(
        url,
        method,
        entity,
        (req, resp) ->
            new ResponseEntity<>(
                resp.bodyTo(type), resp.getHeaders(), resp.getStatusCode()));
  }

  /** A {@link URI} arg skips URI-template handling entirely. */
  public <T> ResponseEntity<T> exchange(
      URI url, HttpMethod method, HttpEntity<?> entity, Class<T> type) {
    return doExchange(
        url,
        method,
        entity,
        (req, resp) ->
            new ResponseEntity<>(
                resp.bodyTo(type), resp.getHeaders(), resp.getStatusCode()));
  }

  private <T> T doExchange(
      Object url,
      HttpMethod method,
      HttpEntity<?> entity,
      RestClient.RequestHeadersSpec.ExchangeFunction<T> fn) {
    RestClient.RequestBodyUriSpec uriSpec = client().method(method);
    RestClient.RequestBodySpec spec =
        url instanceof URI u ? uriSpec.uri(u) : uriSpec.uri((String) url);
    if (entity != null) {
      spec.headers(headers -> headers.putAll(entity.getHeaders()));
      if (entity.getBody() != null) {
        spec.body(entity.getBody());
      }
    }
    return spec.exchange(fn);
  }

  private static <T> ResponseEntity<T> entity(
      RestClient.RequestHeadersSpec.ConvertibleClientHttpResponse resp, Class<T> type)
      throws java.io.IOException {
    return new ResponseEntity<>(
        resp.bodyTo(type), resp.getHeaders(), resp.getStatusCode());
  }
}
