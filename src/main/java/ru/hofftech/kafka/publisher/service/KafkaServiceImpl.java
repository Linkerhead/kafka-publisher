package ru.hofftech.kafka.publisher.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import ru.hofftech.kafka.publisher.config.KafkaPublisherProperties;
import ru.hofftech.kafka.publisher.exception.KafkaPublishException;
import ru.hofftech.kafka.publisher.model.KafkaEnvelopeHeaders;
import ru.hofftech.kafka.publisher.model.KafkaMessage;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;

@RequiredArgsConstructor
public class KafkaServiceImpl implements KafkaService {

    private final StreamBridge streamBridge;
    private final ObjectMapper objectMapper;
    private final KafkaPublisherProperties properties;

    @Override
    public void sendMessage(String bindingName, KafkaMessage<?> message) {
        try {
            boolean sent = streamBridge.send(bindingName, toMessage(message));
            if (!sent) {
                throw new KafkaPublishException(
                        "Kafka message was not accepted by binder. bindingName=" + bindingName
                );
            }
        } catch (Exception e) {
            throw new KafkaPublishException(
                    "Kafka publish failed. bindingName=" + bindingName,
                    e
            );
        }
    }

    private Message<?> toMessage(KafkaMessage<?> message) {
        String keyJson = serializeKey(message.key());

        return MessageBuilder.withPayload(message.payload())
                .setHeader(KafkaEnvelopeHeaders.KEY, keyJson.getBytes(StandardCharsets.UTF_8))
                .setHeader(KafkaEnvelopeHeaders.SOURCE, properties.getSource())
                .setHeader(KafkaEnvelopeHeaders.CREATED,
                        OffsetDateTime.now().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME))
                .setHeader(KafkaEnvelopeHeaders.PAYLOAD_VERSION, message.payloadVersion())
                .setHeader(KafkaEnvelopeHeaders.MESSAGE_ID, message.messageId())
                .setHeader(KafkaEnvelopeHeaders.TYPE, message.type())
                .setHeader(KafkaEnvelopeHeaders.EVENT_TYPE, message.eventType())
                .build();
    }

    private String serializeKey(Object key) {
        try {
            if (key instanceof String str) {
                try {
                    return objectMapper.readTree(str).toString();
                } catch (Exception ignored) {
                    return objectMapper.writeValueAsString(str);
                }
            }
            return objectMapper.writeValueAsString(key);
        } catch (Exception e) {
            throw new KafkaPublishException("Не удалось сериализовать ключ Kafka", e);
        }
    }
}