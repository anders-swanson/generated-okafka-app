package com.example.okafka.transactions;

import java.time.Duration;
import org.oracle.okafka.clients.producer.KafkaProducer;

public final class TransactionalEventsApp {

    private TransactionalEventsApp() {
    }

    public static void main(String[] args) throws Exception {
        OkafkaSettings settings = OkafkaSettings.fromEnvironment();
        TopicAdmin.createTopicIfNeeded(OkafkaProperties.adminProperties(settings), settings.topic());

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(OkafkaProperties.transactionalProducerProperties(settings))) {
            producer.initTransactions();
            EventSchema.createTables(producer.getDBConnection());
        }

        BusinessEvent event = args.length == 0
                ? BusinessEvent.newEvent("{\"type\":\"demo.event\",\"source\":\"okafka\"}")
                : BusinessEvent.newEvent(args[0]);

        try (TransactionalEventProducer producer = TransactionalEventProducer.create(settings)) {
            producer.publish(event);
        }

        int consumed;
        try (TransactionalEventConsumer consumer = TransactionalEventConsumer.create(settings)) {
            consumed = consumer.consumeAtLeast(1, Duration.ofSeconds(30));
        }

        System.out.printf("Published event %s to %s and consumed %d record(s)%n",
                event.id(), settings.topic(), consumed);
    }
}
