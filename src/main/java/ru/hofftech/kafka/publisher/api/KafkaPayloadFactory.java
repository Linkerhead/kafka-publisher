package ru.hofftech.kafka.publisher.api;

public interface KafkaPayloadFactory<S, P> {

    Object buildKey(S source);

    P buildPayload(S source);
}