package org.streamrune.ecommerce.spring;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * The aggregate lock's pool takes its size from {@code spring.datasource.hikari.maximum-pool-size},
 * the application pool's size: a deployment that enlarges the application pool enlarges the lock
 * pool with it, so every command the application pool serves at once can hold a lock connection.
 * The app runs on a database of its own, with the key set to twelve, beside the suite's shared
 * context.
 */
class LockPoolFollowsApplicationPoolIT {

  private static final String DATABASE = "lock_pool_size";

  /** The name of the locker's pool, the {@code pool} tag of its meters. */
  private static final String LOCK_POOL = "streamrune-advisory-lock";

  @Test
  void theLockPoolHasTheConfiguredApplicationPoolSize() throws Exception {
    var postgres = AbstractIntegrationTest.POSTGRES;
    try (Connection conn =
            DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Statement st = conn.createStatement()) {
      st.execute("DROP DATABASE IF EXISTS " + DATABASE + " WITH (FORCE)");
      st.execute("CREATE DATABASE " + DATABASE);
    }
    var rabbit = AbstractIntegrationTest.RABBIT;
    try (ConfigurableApplicationContext app =
        new SpringApplicationBuilder(SpringEcommerceApplication.class)
            .run(
                "--server.port=0",
                "--spring.datasource.url=" + databaseUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.datasource.hikari.maximum-pool-size=12",
                "--spring.rabbitmq.host=" + rabbit.getHost(),
                "--spring.rabbitmq.port=" + rabbit.getAmqpPort(),
                "--spring.rabbitmq.username=" + rabbit.getAdminUsername(),
                "--spring.rabbitmq.password=" + rabbit.getAdminPassword(),
                "--streamrune.projections.auto-discovery.enabled=false",
                "--streamrune.sse.keep-alive-interval=1h")) {
      assertThat(app.getBean(DataSource.class).unwrap(HikariDataSource.class).getMaximumPoolSize())
          .isEqualTo(12);
      Gauge max =
          app.getBean(MeterRegistry.class)
              .find("hikaricp.connections.max")
              .tag("pool", LOCK_POOL)
              .gauge();
      assertThat(max).as("hikaricp.connections.max tagged pool=%s", LOCK_POOL).isNotNull();
      assertThat(max.value()).isEqualTo(12);
    }
  }

  private static String databaseUrl() {
    var postgres = AbstractIntegrationTest.POSTGRES;
    return "jdbc:postgresql://"
        + postgres.getHost()
        + ":"
        + postgres.getMappedPort(5432)
        + "/"
        + DATABASE;
  }
}
