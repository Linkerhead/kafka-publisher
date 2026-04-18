package ru.hofftech.kafka.publisher.service;

import java.util.UUID;
import java.util.function.Function;
import lombok.RequiredArgsConstructor;
import ru.hofftech.kafka.publisher.api.FunctionalKafkaPayloadFactory;
import ru.hofftech.kafka.publisher.api.KafkaPayloadFactory;
import ru.hofftech.kafka.publisher.api.KafkaPublishOperation;
import ru.hofftech.kafka.publisher.config.KafkaPublisherProperties;
import ru.hofftech.kafka.publisher.exception.KafkaPublishException;
import ru.hofftech.kafka.publisher.exception.KafkaPublishSyncException;
import ru.hofftech.kafka.publisher.model.KafkaMessage;

/**
 * Фасадный сервис публикации Kafka-сообщений.
 *
 * <p>Поддерживает: - публикацию с keyExtractor и payloadMapper; - публикацию без key; - публикацию
 * через KafkaPublishOperation; - синхронную публикацию.
 */
@RequiredArgsConstructor
public class KafkaPublisher {

  /** Транспортный сервис отправки сообщений. */
  private final KafkaService kafkaService;

  /** Общие настройки publisher. */
  private final KafkaPublisherProperties properties;

  /**
   * Публикует сообщение в обычном режиме.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param eventType значение header {@code eventType}
   * @param source исходный объект
   * @param keyExtractor функция построения key
   * @param payloadMapper функция построения payload
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   */
  public <S, P> void publish(
      String bindingName,
      String eventType,
      S source,
      Function<S, Object> keyExtractor,
      Function<S, P> payloadMapper) {

    if (keyExtractor == null) {
      throw new KafkaPublishException("Kafka keyExtractor must not be null");
    }
    if (payloadMapper == null) {
      throw new KafkaPublishException("Kafka payloadMapper must not be null");
    }

    KafkaPayloadFactory<S, P> factory =
        new FunctionalKafkaPayloadFactory<>(keyExtractor, payloadMapper);
    KafkaPublishOperation<S, P> operation =
        new KafkaPublishOperation<>(bindingName, eventType, factory);

    publish(operation, source);
  }

  /**
   * Публикует сообщение в обычном режиме без key.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param eventType значение header {@code eventType}
   * @param source исходный объект
   * @param payloadMapper функция построения payload
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   */
  public <S, P> void publish(
      String bindingName, String eventType, S source, Function<S, P> payloadMapper) {

    if (payloadMapper == null) {
      throw new KafkaPublishException("Kafka payloadMapper must not be null");
    }

    publish(bindingName, eventType, source, s -> null, payloadMapper);
  }

  /**
   * Публикует сообщение в обычном режиме на основании операции публикации.
   *
   * @param operation описание операции публикации
   * @param source исходный объект
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   */
  public <S, P> void publish(KafkaPublishOperation<S, P> operation, S source) {
    if (operation == null) {
      throw new KafkaPublishException("Kafka operation must not be null");
    }

    KafkaMessage<P> message = buildMessage(operation, source);
    kafkaService.sendMessage(operation.bindingName(), message);
  }

  /**
   * Публикует сообщение в синхронном режиме.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param eventType значение header {@code eventType}
   * @param source исходный объект
   * @param keyExtractor функция построения key
   * @param payloadMapper функция построения payload
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   * @throws KafkaPublishSyncException если sync-публикация завершилась ошибкой
   */
  public <S, P> void publishSync(
      String bindingName,
      String eventType,
      S source,
      Function<S, Object> keyExtractor,
      Function<S, P> payloadMapper)
      throws KafkaPublishSyncException {

    if (keyExtractor == null) {
      throw new KafkaPublishSyncException("Kafka keyExtractor must not be null");
    }
    if (payloadMapper == null) {
      throw new KafkaPublishSyncException("Kafka payloadMapper must not be null");
    }

    KafkaPayloadFactory<S, P> factory =
        new FunctionalKafkaPayloadFactory<>(keyExtractor, payloadMapper);
    KafkaPublishOperation<S, P> operation =
        new KafkaPublishOperation<>(bindingName, eventType, factory);

    publishSync(operation, source);
  }

  /**
   * Публикует сообщение в синхронном режиме без key.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param eventType значение header {@code eventType}
   * @param source исходный объект
   * @param payloadMapper функция построения payload
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   * @throws KafkaPublishSyncException если sync-публикация завершилась ошибкой
   */
  public <S, P> void publishSync(
      String bindingName, String eventType, S source, Function<S, P> payloadMapper)
      throws KafkaPublishSyncException {

    if (payloadMapper == null) {
      throw new KafkaPublishSyncException("Kafka payloadMapper must not be null");
    }

    publishSync(bindingName, eventType, source, s -> null, payloadMapper);
  }

  /**
   * Публикует сообщение в синхронном режиме на основании операции публикации.
   *
   * @param operation описание операции публикации
   * @param source исходный объект
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   * @throws KafkaPublishSyncException если sync-публикация завершилась ошибкой
   */
  public <S, P> void publishSync(KafkaPublishOperation<S, P> operation, S source)
      throws KafkaPublishSyncException {
    if (operation == null) {
      throw new KafkaPublishSyncException("Kafka operation must not be null");
    }

    KafkaMessage<P> message = buildMessage(operation, source);
    kafkaService.sendMessageSync(operation.bindingName(), message);
  }

  /**
   * Строит внутреннюю модель сообщения.
   *
   * @param operation описание операции публикации
   * @param source исходный объект
   * @param <S> тип исходного объекта
   * @param <P> тип payload
   * @return внутренняя модель сообщения
   */
  private <S, P> KafkaMessage<P> buildMessage(KafkaPublishOperation<S, P> operation, S source) {
    return KafkaMessage.<P>builder()
        .key(operation.factory().buildKey(source))
        .payload(operation.factory().buildPayload(source))
        .eventType(operation.eventType())
        .payloadVersion(properties.getPayloadVersion())
        .type(properties.getType())
        .messageId(UUID.randomUUID().toString())
        .build();
  }
}
