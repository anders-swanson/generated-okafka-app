package com.example.okafka.transactions;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.oracle.okafka.clients.admin.AdminClient;

public final class TopicAdmin {

    private TopicAdmin() {
    }

    public static void createTopicIfNeeded(Properties okafkaProperties, String topicName) {
        NewTopic topic = new NewTopic(topicName, 1, (short) 0);
        try (Admin admin = AdminClient.create(okafkaProperties)) {
            admin.createTopics(List.of(topic)).all().get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while creating OKafka topic " + topicName, exception);
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof TopicExistsException) {
                return;
            }
            throw new IllegalStateException("Unable to create OKafka topic " + topicName, exception);
        }
    }
}
