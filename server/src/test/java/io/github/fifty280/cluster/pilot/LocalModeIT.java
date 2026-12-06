package io.github.fifty280.cluster.pilot;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-001.2 — local mode: the HTTP listener binds loopback only and requires no
 * authentication. `GET /api/contexts` answers 200 with the (possibly empty)
 * context list provided by the {@code CredentialSource} extension point.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class LocalModeIT {

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  @Autowired Environment environment;

  @Test
  void listenerBindsLoopbackOnly() throws Exception {
    String address = environment.getProperty("server.address");
    assertThat(address).as("server.address must be configured").isNotBlank();
    assertThat(InetAddress.getByName(address).isLoopbackAddress())
        .as("server.address %s must resolve to a loopback address", address)
        .isTrue();
  }

  @Test
  void contextsEndpointRequiresNoAuthentication() {
    ResponseEntity<String> response =
        restTemplate.getForEntity("http://127.0.0.1:" + port + "/api/contexts", String.class);

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    // Default no-op CredentialSource -> empty context list, not an auth challenge.
    assertThat(response.getBody()).isEqualTo("[]");
  }
}
