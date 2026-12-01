package io.github.sullis.valkey.playground;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.junit.jupiter.api.ClassTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs a test class against a {@link ValkeyCluster}, once per Valkey version listed in
 * {@link #versions()}. Backed by JUnit's {@link ClassTemplate} and {@link ValkeyClusterExtension},
 * so each version gets one freshly formed cluster shared across every test method in the class,
 * and {@link ValkeyCluster} and {@link org.testcontainers.utility.DockerImageName} can be injected
 * as constructor or test-method parameters.
 *
 * <p>When {@link #versions()} is left empty, the class runs once against
 * {@link ValkeyImage#DEFAULT_VALKEY_IMAGE}.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@ClassTemplate
@ExtendWith(ValkeyClusterExtension.class)
@interface ValkeyClusterTest {
  /** Number of primary shards in the cluster (must be at least 3). */
  int shards() default 3;

  /** Valkey versions to run the test class against; empty means {@link ValkeyImage#DEFAULT_VALKEY_IMAGE}. */
  ValkeyVersion[] versions() default {};
}
