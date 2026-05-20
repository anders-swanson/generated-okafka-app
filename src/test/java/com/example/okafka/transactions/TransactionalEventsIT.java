package com.example.okafka.transactions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Locale;
import java.util.UUID;
import oracle.jdbc.pool.OracleDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.MountableFile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class TransactionalEventsIT {

    private static final String ORACLE_IMAGE = "gvenzl/oracle-free:23.26.1-slim-faststart";
    private static final String TEST_USER = "testuser";
    private static final String TEST_PASSWORD = "Welcome123#";

    @Container
    private static final OracleContainer ORACLE = new OracleContainer(ORACLE_IMAGE)
            .withStartupTimeout(Duration.ofMinutes(4))
            .withUsername(TEST_USER)
            .withPassword(TEST_PASSWORD);

    private static OracleDataSource dataSource;
    private static Path okafkaConfigDirectory;

    @BeforeAll
    static void configureDatabase() throws Exception {
        ORACLE.copyFileToContainer(MountableFile.forClasspathResource("okafka.sql"), "/tmp/okafka.sql");
        org.testcontainers.containers.Container.ExecResult result =
                ORACLE.execInContainer("sqlplus", "sys / as sysdba", "@/tmp/okafka.sql");
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("Unable to apply OKafka grants: " + result.getStderr());
        }

        dataSource = new OracleDataSource();
        dataSource.setURL(ORACLE.getJdbcUrl());
        dataSource.setUser(TEST_USER);
        dataSource.setPassword(TEST_PASSWORD);

        okafkaConfigDirectory = Files.createTempDirectory("okafka-tns-admin-");
        Files.writeString(okafkaConfigDirectory.resolve("ojdbc.properties"), """
                user = testuser
                password = Welcome123#
                """);

        try (Connection connection = dataSource.getConnection()) {
            EventSchema.createTables(connection);
        }
    }

    @BeforeEach
    void resetTables() throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.executeUpdate("truncate table produced_events");
            statement.executeUpdate("truncate table consumed_events");
        }
    }

    @Test
    void transactionalProducerCommitsEventAndDatabaseWork() throws Exception {
        OkafkaSettings settings = settings(uniqueName("EVT"), uniqueName("GRP"));
        TopicAdmin.createTopicIfNeeded(OkafkaProperties.adminProperties(settings), settings.topic());
        BusinessEvent event = BusinessEvent.newEvent("{\"type\":\"order.created\",\"amount\":42}");

        try (TransactionalEventProducer producer = TransactionalEventProducer.create(settings)) {
            producer.publish(event);
        }

        assertThat(countRows("produced_events", event.id())).isEqualTo(1);

        try (TransactionalEventConsumer consumer = TransactionalEventConsumer.create(settings)) {
            assertThat(consumer.consumeAtLeast(1, Duration.ofSeconds(30))).isEqualTo(1);
        }
        assertThat(countRows("consumed_events", event.id())).isEqualTo(1);
    }

    @Test
    void producerAbortRollsBackDatabaseWorkAndKafkaRecord() throws Exception {
        OkafkaSettings settings = settings(uniqueName("EVT"), uniqueName("GRP"));
        TopicAdmin.createTopicIfNeeded(OkafkaProperties.adminProperties(settings), settings.topic());
        BusinessEvent event = BusinessEvent.newEvent("{\"type\":\"order.created\",\"amount\":99}");

        try (TransactionalEventProducer producer = TransactionalEventProducer.create(settings)) {
            assertThatThrownBy(() -> producer.publishAndAbortAfterDatabaseWrite(event))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Simulated failure");
        }

        assertThat(countRows("produced_events", event.id())).isZero();
        try (TransactionalEventConsumer consumer = TransactionalEventConsumer.create(settings)) {
            assertThat(consumer.consumeAtLeast(1, Duration.ofSeconds(5))).isZero();
        }
    }

    @Test
    void consumerRollbackKeepsOffsetUncommittedUntilProcessingSucceeds() throws Exception {
        OkafkaSettings settings = settings(uniqueName("EVT"), uniqueName("GRP"));
        TopicAdmin.createTopicIfNeeded(OkafkaProperties.adminProperties(settings), settings.topic());
        BusinessEvent event = BusinessEvent.newEvent("{\"type\":\"invoice.created\",\"amount\":18}");

        try (TransactionalEventProducer producer = TransactionalEventProducer.create(settings)) {
            producer.publish(event);
        }

        try (TransactionalEventConsumer consumer = TransactionalEventConsumer.create(settings)) {
            assertThatThrownBy(() -> consumer.consumeAndRollbackAfterDatabaseWrite(1, Duration.ofSeconds(30)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Simulated failure");
        }

        assertThat(countRows("consumed_events", event.id())).isZero();

        try (TransactionalEventConsumer consumer = TransactionalEventConsumer.create(settings)) {
            assertThat(consumer.consumeAtLeast(1, Duration.ofSeconds(30))).isEqualTo(1);
        }
        assertThat(countRows("consumed_events", event.id())).isEqualTo(1);
    }

    private static OkafkaSettings settings(String topic, String consumerGroup) {
        return new OkafkaSettings(
                "freepdb1",
                okafkaConfigDirectory,
                "PLAINTEXT",
                "localhost:" + ORACLE.getOraclePort(),
                null,
                topic,
                consumerGroup);
    }

    private static String uniqueName(String prefix) {
        String suffix = UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 12)
                .toUpperCase(Locale.ROOT);
        return prefix + suffix;
    }

    private static int countRows(String table, String eventId) throws Exception {
        String sql = "select count(*) from " + table + " where event_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, eventId);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return resultSet.getInt(1);
            }
        }
    }
}
