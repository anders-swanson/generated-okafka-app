package com.example.okafka.transactions;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;

public record OkafkaSettings(
        String serviceName,
        Path tnsAdminDirectory,
        String securityProtocol,
        String bootstrapServers,
        String tnsAlias,
        String topic,
        String consumerGroup) {

    public OkafkaSettings {
        Objects.requireNonNull(serviceName, "serviceName must not be null");
        Objects.requireNonNull(tnsAdminDirectory, "tnsAdminDirectory must not be null");
        Objects.requireNonNull(securityProtocol, "securityProtocol must not be null");
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(consumerGroup, "consumerGroup must not be null");
        securityProtocol = securityProtocol.toUpperCase(Locale.ROOT);

        if (serviceName.isBlank()) {
            throw new IllegalArgumentException("serviceName must not be blank");
        }
        if (!"PLAINTEXT".equals(securityProtocol) && !"SSL".equals(securityProtocol)) {
            throw new IllegalArgumentException("securityProtocol must be PLAINTEXT or SSL");
        }
        if (topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (consumerGroup.isBlank()) {
            throw new IllegalArgumentException("consumerGroup must not be blank");
        }
    }

    public static OkafkaSettings fromEnvironment() {
        return new OkafkaSettings(
                env("OKAFKA_SERVICE_NAME", "freepdb1"),
                Path.of(env("OKAFKA_TNS_ADMIN", "src/main/resources/okafka")),
                env("OKAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
                env("OKAFKA_BOOTSTRAP_SERVERS", "localhost:1521"),
                env("OKAFKA_TNS_ALIAS", null),
                env("OKAFKA_TOPIC", "TX_EVENTS"),
                env("OKAFKA_CONSUMER_GROUP", "TX_EVENTS_APP"));
    }

    String requireBootstrapServers() {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new IllegalStateException("OKAFKA_BOOTSTRAP_SERVERS is required for PLAINTEXT");
        }
        return bootstrapServers;
    }

    String requireTnsAlias() {
        if (tnsAlias == null || tnsAlias.isBlank()) {
            throw new IllegalStateException("OKAFKA_TNS_ALIAS is required for SSL");
        }
        return tnsAlias;
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
