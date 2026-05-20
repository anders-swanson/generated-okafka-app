package com.example.okafka.transactions;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.oracle.okafka.clients.consumer.KafkaConsumer;

public final class TransactionalEventConsumer implements AutoCloseable {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(250);
    private static final String INSERT_CONSUMED_EVENT = """
            insert into consumed_events (event_id, payload, consumed_at)
            values (?, ?, ?)
            """;

    private final KafkaConsumer<String, String> consumer;

    public TransactionalEventConsumer(KafkaConsumer<String, String> consumer, String topic) {
        this.consumer = consumer;
        this.consumer.subscribe(List.of(topic));
    }

    public static TransactionalEventConsumer create(OkafkaSettings settings) {
        Properties properties = OkafkaProperties.consumerProperties(settings);
        return new TransactionalEventConsumer(new KafkaConsumer<>(properties), settings.topic());
    }

    public int consumeAtLeast(int expectedRecords, Duration timeout) throws Exception {
        return pollAndProcess(expectedRecords, timeout, false);
    }

    void consumeAndRollbackAfterDatabaseWrite(int expectedRecords, Duration timeout) throws Exception {
        pollAndProcess(expectedRecords, timeout, true);
    }

    private int pollAndProcess(int expectedRecords, Duration timeout, boolean failAfterDatabaseWrite)
            throws Exception {
        int processed = 0;
        Instant deadline = Instant.now().plus(timeout);
        while (processed < expectedRecords && Instant.now().isBefore(deadline)) {
            ConsumerRecords<String, String> records = consumer.poll(POLL_INTERVAL);
            if (records.isEmpty()) {
                continue;
            }
            persistAndCommit(records, failAfterDatabaseWrite);
            processed += records.count();
        }
        return processed;
    }

    private void persistAndCommit(ConsumerRecords<String, String> records, boolean failAfterDatabaseWrite)
            throws Exception {
        Connection connection = consumer.getDBConnection();
        try {
            for (ConsumerRecord<String, String> record : records) {
                insertConsumedEvent(connection, record);
            }
            if (failAfterDatabaseWrite) {
                throw new IllegalStateException("Simulated failure before consumer commit");
            }
            consumer.commitSync();
        } catch (Exception exception) {
            connection.rollback();
            throw exception;
        }
    }

    private void insertConsumedEvent(Connection connection, ConsumerRecord<String, String> record) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_CONSUMED_EVENT)) {
            statement.setString(1, record.key());
            statement.setString(2, record.value());
            statement.setTimestamp(3, Timestamp.from(Instant.now()));
            statement.executeUpdate();
        }
    }

    @Override
    public void close() {
        consumer.close();
    }
}
