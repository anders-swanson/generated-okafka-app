package com.example.okafka.transactions;

import java.util.Locale;
import java.util.Properties;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class OkafkaProperties {

    private OkafkaProperties() {
    }

    public static Properties adminProperties(OkafkaSettings settings) {
        return baseProperties(settings);
    }

    public static Properties transactionalProducerProperties(OkafkaSettings settings) {
        Properties properties = baseProperties(settings);
        properties.put("enable.idempotence", "true");
        properties.put("oracle.transactional.producer", "true");
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        return properties;
    }

    public static Properties consumerProperties(OkafkaSettings settings) {
        Properties properties = baseProperties(settings);
        properties.put("group.id", settings.consumerGroup());
        properties.put("enable.auto.commit", "false");
        properties.put("auto.offset.reset", "earliest");
        properties.put("key.deserializer", StringDeserializer.class.getName());
        properties.put("value.deserializer", StringDeserializer.class.getName());
        return properties;
    }

    private static Properties baseProperties(OkafkaSettings settings) {
        Properties properties = new Properties();
        properties.put("oracle.service.name", settings.serviceName());
        properties.put("oracle.net.tns_admin", settings.tnsAdminDirectory().toAbsolutePath().toString());
        properties.put("security.protocol", settings.securityProtocol());

        if ("SSL".equals(settings.securityProtocol().toUpperCase(Locale.ROOT))) {
            properties.put("tns.alias", settings.requireTnsAlias());
        } else {
            properties.put("bootstrap.servers", settings.requireBootstrapServers());
        }
        return properties;
    }
}
