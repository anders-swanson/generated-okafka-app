package com.example.okafka.transactions;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Properties;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.oracle.okafka.clients.producer.KafkaProducer;

public final class TransactionalEventProducer implements AutoCloseable {

    private static final String INSERT_PRODUCED_EVENT = """
            insert into produced_events (event_id, payload, produced_at)
            values (?, ?, ?)
            """;

    private final KafkaProducer<String, String> producer;
    private final String topic;

    public TransactionalEventProducer(KafkaProducer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
        this.producer.initTransactions();
    }

    public static TransactionalEventProducer create(OkafkaSettings settings) {
        Properties properties = OkafkaProperties.transactionalProducerProperties(settings);
        return new TransactionalEventProducer(new KafkaProducer<>(properties), settings.topic());
    }

    public void publish(BusinessEvent event) throws Exception {
        publish(event, false);
    }

    void publishAndAbortAfterDatabaseWrite(BusinessEvent event) throws Exception {
        publish(event, true);
    }

    private void publish(BusinessEvent event, boolean failAfterDatabaseWrite) throws Exception {
        producer.beginTransaction();
        try {
            producer.send(new ProducerRecord<>(topic, event.id(), event.payload())).get();
            insertProducedEvent(producer.getDBConnection(), event);
            if (failAfterDatabaseWrite) {
                throw new IllegalStateException("Simulated failure before producer commit");
            }
            producer.commitTransaction();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            abortAndRethrow(exception);
        } catch (Exception exception) {
            abortAndRethrow(exception);
        }
    }

    private void insertProducedEvent(Connection connection, BusinessEvent event) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(INSERT_PRODUCED_EVENT)) {
            statement.setString(1, event.id());
            statement.setString(2, event.payload());
            statement.setTimestamp(3, Timestamp.from(Instant.now()));
            statement.executeUpdate();
        }
    }

    private void abortAndRethrow(Exception exception) throws Exception {
        try {
            producer.abortTransaction();
        } catch (RuntimeException abortException) {
            exception.addSuppressed(abortException);
        }
        throw exception;
    }

    @Override
    public void close() {
        producer.close();
    }
}
