package ru.hofftech.kafka.publisher.api;

public record KafkaPublishOperation<S, P>(
        String bindingName,
        String eventType,
        KafkaPayloadFactory<S, P> factory
) {}