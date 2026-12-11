package io.github.sullis.valkey.playground;

import org.testcontainers.utility.DockerImageName;

/**
 * Supported Valkey versions selectable from annotations such as {@link ValkeyClusterTest}. Each
 * constant delegates to the pinned {@link DockerImageName} in {@link ValkeyImage} so that version
 * bumps stay in one place.
 */
enum ValkeyVersion {
  VALKEY_8(ValkeyImage.VALKEY_8),
  VALKEY_9_1(ValkeyImage.VALKEY_9_1),
  VALKEY_9_2(ValkeyImage.VALKEY_9_2);

  private final DockerImageName image;

  ValkeyVersion(final DockerImageName image) {
    this.image = image;
  }

  DockerImageName image() {
    return image;
  }
}
