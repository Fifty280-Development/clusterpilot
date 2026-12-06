package io.github.fifty280.cluster.pilot.config;

import java.io.IOException;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.jspecify.annotations.NonNull;
import org.springframework.web.servlet.config.annotation.ResourceHandlerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.web.servlet.resource.PathResourceResolver;

/**
 * REQ-001.4 — SPA fallback: GET requests for paths that do not resolve to a real
 * static asset and do not target a backend namespace are answered with the
 * embedded {@code index.html}, so Angular client-side routes (deep links,
 * reloads) resolve.
 *
 * <p>Backend namespaces ({@code api/}, {@code actuator/}, {@code ws/}) never fall
 * back — an unknown path there is a 404, not HTML. The resource handler only
 * serves GET/HEAD, so non-GET requests are unaffected.
 */
@Configuration
public class SpaFallbackConfig implements WebMvcConfigurer {

  /** Path prefixes that must never receive the SPA fallback. */
  private static final String[] BACKEND_PREFIXES = {"api/", "actuator/", "ws/"};

  /**
   * Outermost filter so its response wrapper sees every {@code Cache-Control}
   * write — including security's on-commit header writer.
   */
  @Bean
  FilterRegistrationBean<StaticAssetCacheFilter> staticAssetCacheFilter() {
    FilterRegistrationBean<StaticAssetCacheFilter> registration =
        new FilterRegistrationBean<>(new StaticAssetCacheFilter());
    registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
    return registration;
  }

  @Override
  public void addResourceHandlers(@NonNull ResourceHandlerRegistry registry) {
    registry
        .addResourceHandler("/**")
        .addResourceLocations("classpath:/static/")
        .resourceChain(true)
        .addResolver(
            new PathResourceResolver() {
              @Override
              protected Resource getResource(
                  @NonNull String resourcePath, @NonNull Resource location) throws IOException {
                Resource requested = location.createRelative(resourcePath);
                if (requested.exists() && requested.isReadable()) {
                  return requested;
                }
                for (String prefix : BACKEND_PREFIXES) {
                  if (resourcePath.startsWith(prefix)) {
                    return null; // backend namespace: no SPA fallback -> 404
                  }
                }
                return new ClassPathResource("/static/index.html");
              }
            });
  }
}
