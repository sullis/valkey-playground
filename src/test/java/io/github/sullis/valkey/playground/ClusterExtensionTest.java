package io.github.sullis.valkey.playground;

import org.junit.jupiter.api.Test;
import org.testcontainers.utility.DockerImageName;

import static io.github.sullis.valkey.playground.Futures.get;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * That {@link ValkeyClusterTest} with its default attributes forms a ready three-shard cluster on
 * {@link ValkeyImage#DEFAULT_VALKEY_IMAGE} and injects both {@link ValkeyCluster} and
 * {@link DockerImageName} into test methods.
 *
 * <p>Its own class because {@link ClusterTest} supplies an explicit {@code versions} list; this
 * one exercises the default single-version path.
 */
@ValkeyClusterTest
public class ClusterExtensionTest {
  @Test
  void theAnnotationFormsAReadyClusterOnTheDefaultImage(
      final ValkeyCluster cluster, final DockerImageName image) throws Exception {
    assertThat(image).isEqualTo(ValkeyImage.DEFAULT_VALKEY_IMAGE);
    assertThat(cluster.numShards()).isEqualTo(3);
    assertThat(get(cluster.client().clusterShards())).hasSize(3);
  }
}
