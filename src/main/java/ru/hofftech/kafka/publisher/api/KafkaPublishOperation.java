package ru.hofftech.kafka.publisher.api;

import ru.hofftech.kafka.publisher.exception.KafkaPublishException;

/**
 * Описание операции публикации.
 *
 * @param bindingName имя output-binding Spring Cloud Stream
 * @param eventType значение business header eventType
 * @param factory компонент построения key и payload
 * @param <S> тип исходного объекта
 * @param <P> тип payload сообщения
 */
public record KafkaPublishOperation<S, P>(
    String bindingName, String eventType, KafkaPayloadFactory<S, P> factory) {

  /** Валидирует обязательные параметры операции публикации. */
  public KafkaPublishOperation {
    if (bindingName == null || bindingName.isBlank()) {
      throw new KafkaPublishException("Kafka bindingName must not be blank");
    }
    if (eventType == null || eventType.isBlank()) {
      throw new KafkaPublishException("Kafka eventType must not be blank");
    }
    if (factory == null) {
      throw new KafkaPublishException("Kafka operation factory must not be null");
    }
  }
}
