package ru.hofftech.kafka.publisher.model;

import lombok.Builder;

/**
 * Внутренняя модель сообщения перед преобразованием в Spring Message.
 *
 * @param key Kafka key; может быть {@code null}
 * @param payload payload сообщения
 * @param eventType значение header {@code eventType}
 * @param payloadVersion значение header {@code payloadVersion}
 * @param type значение header {@code type}
 * @param messageId значение header {@code messageId}
 * @param <P> тип payload
 */
@Builder
public record KafkaMessage<P>(
    Object key,
    P payload,
    String eventType,
    String payloadVersion,
    String type,
    String messageId) {}
