package io.github.sullis.valkey.playground;

import glide.api.GlideClient;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static io.github.sullis.valkey.playground.Futures.get;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a primary and replica started with {@code requirepass} do with credentials: refuse
 * anonymous commands, accept the right password, and keep replicating, which only works because
 * the replica was given {@code masterauth}.
 */
public class AuthenticationTest {
  private static final String PASSWORD = "correct-horse-battery-staple";

  @RegisterExtension
  static ValkeyReplication servers = ValkeyReplication.withPassword(PASSWORD, 1);

  @Test
  void anUnauthenticatedCommandIsRejectedOnEveryNode() throws Exception {
    assertThat(servers.valkeyCli(servers.primary(), "ping")).contains("NOAUTH");
    assertThat(servers.valkeyCli(servers.replica(0), "ping")).contains("NOAUTH");
  }

  @Test
  void theCorrectPasswordIsAccepted() throws Exception {
    assertThat(servers.valkeyCli(servers.primary(), "-a", PASSWORD, "--no-auth-warning", "ping"))
        .contains("PONG");
    assertThat(servers.valkeyCli(servers.replica(0), "-a", PASSWORD, "--no-auth-warning", "ping"))
        .contains("PONG");
  }

  @Test
  void aWrongPasswordIsRejected() throws Exception {
    // AUTH as a command rather than -a: with -a, valkey-cli reports a failed AUTH on stderr and
    // carries on to run the next command unauthenticated.
    assertThat(servers.valkeyCli(servers.primary(), "auth", "wrong")).contains("WRONGPASS");
  }

  @Test
  void aClientWithTheWrongPasswordCannotConnect() {
    assertThatThrownBy(() -> servers.primaryClientWithPassword("wrong"))
        .hasStackTraceContaining("WRONGPASS");
  }

  @Test
  void aClientWithNoPasswordCannotUseTheServer() {
    assertThatThrownBy(() -> {
      GlideClient client = servers.primaryClientWithPassword(null);
      get(client.ping());
    }).hasStackTraceContaining("NOAUTH");
  }

  @Test
  void anAuthenticatedWriteReplicatesToTheAuthenticatedReplica() throws Exception {
    GlideClient primaryClient = servers.primaryClient();
    String key = UUID.randomUUID().toString();
    String value = "authenticated-" + key;
    get(primaryClient.set(key, value));

    // The WAIT barrier only passes if the replica authenticated to the primary with masterauth.
    servers.awaitReplication(primaryClient);
    assertThat(get(servers.replicaReadingClient().get(key))).isEqualTo(value);
  }
}
