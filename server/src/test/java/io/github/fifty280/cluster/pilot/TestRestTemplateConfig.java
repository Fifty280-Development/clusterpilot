package io.github.fifty280.cluster.pilot;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * Supplies the {@link LocalRestClient} that every RANDOM_PORT test used to
 * get from Spring Boot's {@code TestRestTemplate} auto-configuration
 * (removed in Boot 4.2): a client rooted at the running server so call
 * sites keep passing relative URIs. Component-scanned from the test
 * classpath.
 */
@Configuration
class TestRestTemplateConfig {

  @Bean
  LocalRestClient localRestClient(Environment environment) {
    return new LocalRestClient(environment);
  }
}
