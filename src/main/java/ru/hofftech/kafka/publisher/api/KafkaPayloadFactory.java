package ru.hofftech.kafka.publisher.api;

/**
 * Контракт построения Kafka key и payload из исходного объекта.
 *
 * @param <S> тип исходного объекта
 * @param <P> тип payload сообщения
 */
public interface KafkaPayloadFactory<S, P> {

  /**
   * Строит key сообщения.
   *
   * @param source исходный объект
   * @return key сообщения; может быть {@code null}
   */
  Object buildKey(S source);

  /**
   * Строит payload сообщения.
   *
   * @param source исходный объект
   * @return payload сообщения
   */
  P buildPayload(S source);
}
