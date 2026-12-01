package org.streamrune.ecommerce.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.context.annotation.Property;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * The aggregate lock's pool takes its size from {@code datasources.default.maximum-pool-size}, the
 * application pool's size: a deployment that enlarges the application pool enlarges the lock pool
 * with it, so every command the application pool serves at once can hold a lock connection.
 */
@MicronautTest(transactional = false)
@Property(name = "datasources.default.maximum-pool-size", value = "12")
class LockPoolFollowsApplicationPoolIT extends AbstractIntegrationTest {

  /** The name of the locker's pool, the {@code pool} tag of its meters. */
  private static final String LOCK_POOL = "streamrune-advisory-lock";

  @Inject DataSource dataSource;

  @Inject MeterRegistry meterRegistry;

  @Test
  void theLockPoolHasTheConfiguredApplicationPoolSize() throws Exception {
    assertThat(dataSource.unwrap(HikariDataSource.class).getMaximumPoolSize()).isEqualTo(12);
    Gauge max = meterRegistry.find("hikaricp.connections.max").tag("pool", LOCK_POOL).gauge();
    assertThat(max).as("hikaricp.connections.max tagged pool=%s", LOCK_POOL).isNotNull();
    assertThat(max.value()).isEqualTo(12);
  }
}
