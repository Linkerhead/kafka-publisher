package ru.hofftech.kafka.publisher.model;

import lombok.Builder;

@Builder
public record KafkaMessage<P>(
        Object key,
        P payload,
        String eventType,
        String payloadVersion,
        String type,
        String messageId
) {}