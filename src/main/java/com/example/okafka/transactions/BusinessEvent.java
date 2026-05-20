package com.example.okafka.transactions;

import java.util.Objects;
import java.util.UUID;

public record BusinessEvent(String id, String payload) {

    public BusinessEvent {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        if (id.isBlank()) {
            throw new IllegalArgumentException("id must not be blank");
        }
        if (payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be blank");
        }
    }

    public static BusinessEvent newEvent(String payload) {
        return new BusinessEvent(UUID.randomUUID().toString(), payload);
    }
}
