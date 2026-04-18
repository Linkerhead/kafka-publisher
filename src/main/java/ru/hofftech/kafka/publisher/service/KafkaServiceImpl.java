package ru.hofftech.kafka.publisher.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import lombok.RequiredArgsConstructor;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import ru.hofftech.kafka.publisher.config.KafkaPublisherProperties;
import ru.hofftech.kafka.publisher.exception.KafkaPublishException;
import ru.hofftech.kafka.publisher.exception.KafkaPublishSyncException;
import ru.hofftech.kafka.publisher.model.KafkaEnvelopeHeaders;
import ru.hofftech.kafka.publisher.model.KafkaMessage;

/** Реализация транспортного сервиса публикации через {@link StreamBridge}. */
@RequiredArgsConstructor
public class KafkaServiceImpl implements KafkaService {

  /** Компонент отправки сообщений в binding. */
  private final StreamBridge streamBridge;

  /** Jackson ObjectMapper для сериализации Kafka key. */
  private final ObjectMapper objectMapper;

  /** Общие настройки publisher. */
  private final KafkaPublisherProperties properties;

  /**
   * Отправляет сообщение в обычном режиме.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param message внутренняя модель сообщения
   */
  @Override
  public void sendMessage(String bindingName, KafkaMessage<?> message) {
    try {
      boolean sent = streamBridge.send(bindingName, toMessage(message));
      if (!sent) {
        throw new KafkaPublishException(
            "Kafka message was not accepted by binder. bindingName=" + bindingName);
      }
    } catch (KafkaPublishException e) {
      throw e;
    } catch (Exception e) {
      throw new KafkaPublishException("Kafka publish failed. bindingName=" + bindingName, e);
    }
  }

  /**
   * Отправляет сообщение в синхронном режиме.
   *
   * <p>Предполагается, что binding настроен с sync=true на стороне binder.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param message внутренняя модель сообщения
   * @throws KafkaPublishSyncException если отправка завершилась ошибкой
   */
  @Override
  public void sendMessageSync(String bindingName, KafkaMessage<?> message)
      throws KafkaPublishSyncException {
    try {
      boolean sent = streamBridge.send(bindingName, toMessage(message));
      if (!sent) {
        throw new KafkaPublishSyncException(
            "Kafka sync message was not accepted by binder. bindingName=" + bindingName);
      }
    } catch (KafkaPublishSyncException e) {
      throw e;
    } catch (Exception e) {
      throw new KafkaPublishSyncException(
          "Kafka sync publish failed. bindingName=" + bindingName, e);
    }
  }

  /**
   * Преобразует внутреннюю модель сообщения в Spring Message.
   *
   * @param message внутренняя модель сообщения
   * @return Spring Message для отправки через binder
   */
  private Message<?> toMessage(KafkaMessage<?> message) {
    MessageBuilder<?> builder =
        MessageBuilder.withPayload(message.payload())
            .setHeader(KafkaEnvelopeHeaders.SOURCE, properties.getSource())
            .setHeader(
                KafkaEnvelopeHeaders.CREATED,
                OffsetDateTime.now().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME))
            .setHeader(KafkaEnvelopeHeaders.PAYLOAD_VERSION, message.payloadVersion())
            .setHeader(KafkaEnvelopeHeaders.MESSAGE_ID, message.messageId())
            .setHeader(KafkaEnvelopeHeaders.TYPE, message.type())
            .setHeader(KafkaEnvelopeHeaders.EVENT_TYPE, message.eventType());

    if (message.key() != null) {
      String keyJson = serializeKey(message.key());
      builder.setHeader(KafkaEnvelopeHeaders.KEY, keyJson.getBytes(StandardCharsets.UTF_8));
    }

    return builder.build();
  }

  /**
   * Сериализует Kafka key в JSON-строку.
   *
   * @param key исходный key
   * @return JSON-представление key
   */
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
      throw new KafkaPublishException("Failed to serialize Kafka key", e);
    }
  }
}
