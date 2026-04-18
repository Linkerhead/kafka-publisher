package ru.hofftech.kafka.publisher.service;

import lombok.RequiredArgsConstructor;
import ru.hofftech.kafka.publisher.api.KafkaPublishOperation;
import ru.hofftech.kafka.publisher.config.KafkaPublisherProperties;
import ru.hofftech.kafka.publisher.exception.KafkaPublishException;
import ru.hofftech.kafka.publisher.model.KafkaMessage;

import java.util.UUID;

@RequiredArgsConstructor
public class KafkaPublisher {

    private final KafkaService kafkaService;
    private final KafkaPublisherProperties properties;

    public <S, P> void publish(KafkaPublishOperation<S, P> operation, S source) {
        if (operation == null) {
            throw new KafkaPublishException("Kafka operation must not be null");
        }
        if (operation.factory() == null) {
            throw new KafkaPublishException("Kafka operation factory must not be null");
        }
        if (operation.bindingName() == null || operation.bindingName().isBlank()) {
            throw new KafkaPublishException("Kafka bindingName must not be blank");
        }
        if (operation.eventType() == null || operation.eventType().isBlank()) {
            throw new KafkaPublishException("Kafka eventType must not be blank");
        }

        KafkaMessage<P> message = KafkaMessage.<P>builder()
                .key(operation.factory().buildKey(source))
                .payload(operation.factory().buildPayload(source))
                .eventType(operation.eventType())
                .payloadVersion(properties.getPayloadVersion())
                .type(properties.getType())
                .messageId(UUID.randomUUID().toString())
                .build();

        kafkaService.sendMessage(operation.bindingName(), message);
    }
}