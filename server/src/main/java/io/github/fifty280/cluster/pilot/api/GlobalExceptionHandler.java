package io.github.fifty280.cluster.pilot.api;

import io.fabric8.kubernetes.client.KubernetesClientException;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * Global exception handler capturing unhandled client, completion, and transport exceptions
 * across all REST endpoints.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

  private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

  @ExceptionHandler(CompletionException.class)
  public ResponseEntity<Map<String, String>> handleCompletionException(CompletionException e) {
    Throwable cause = e.getCause() != null ? e.getCause() : e;
    if (cause instanceof KubernetesClientException k8s) {
      return handleKubernetesClientException(k8s);
    }
    String msg = cause.getMessage() != null ? cause.getMessage() : "Upstream connection error";
    log.warn("Upstream connection error in asynchronous request: {}", msg, e);
    return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
        .body(Map.of("error", "Upstream connection error: " + msg));
  }

  @ExceptionHandler(KubernetesClientException.class)
  public ResponseEntity<Map<String, String>> handleKubernetesClientException(KubernetesClientException e) {
    int code = e.getCode() > 0 && e.getCode() < 600 ? e.getCode() : 502;
    String msg = e.getMessage() != null ? e.getMessage() : "Kubernetes API error";
    log.warn("Kubernetes client error (HTTP {}): {}", code, msg);
    return ResponseEntity.status(code).body(Map.of("error", msg));
  }

  @ExceptionHandler(IOException.class)
  public ResponseEntity<Map<String, String>> handleIOException(IOException e) {
    String msg = e.getMessage() != null ? e.getMessage() : "I/O error communicating with upstream cluster";
    log.warn("I/O error communicating with upstream: {}", msg);
    return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
        .body(Map.of("error", msg));
  }
}
