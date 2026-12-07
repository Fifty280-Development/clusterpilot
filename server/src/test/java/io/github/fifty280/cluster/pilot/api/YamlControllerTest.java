package io.github.fifty280.cluster.pilot.api;

import static org.assertj.core.api.Assertions.assertThat;

import io.fabric8.kubernetes.client.KubernetesClientException;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/**
 * The controller's {@code KubernetesClientException} mapping: the cluster's
 * real status is surfaced for standard 4xx, but a non-standard code (e.g. 499
 * from a proxy in front of the API server) must fall back to 502 — never an
 * unhandled 500 from {@code HttpStatus.valueOf} throwing.
 */
class YamlControllerTest {

  private final YamlController controller = new YamlController(null);

  @Test
  void standard_4xx_is_surfaced_verbatim() {
    ResponseEntity<Map<String, String>> response =
        controller.clusterError(new KubernetesClientException("unprocessable", 422, null));

    assertThat(response.getStatusCode().value()).isEqualTo(422);
    assertThat(response.getBody()).containsEntry("error", "unprocessable");
  }

  @Test
  void non_standard_4xx_falls_back_to_bad_gateway() {
    // 499 is not in the HttpStatus enum — valueOf would throw → 500
    ResponseEntity<Map<String, String>> response =
        controller.clusterError(new KubernetesClientException("client closed", 499, null));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody()).containsEntry("error", "client closed");
  }

  @Test
  void non_4xx_code_maps_to_bad_gateway() {
    ResponseEntity<Map<String, String>> response =
        controller.clusterError(new KubernetesClientException("cluster gone", 503, null));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
  }
}
