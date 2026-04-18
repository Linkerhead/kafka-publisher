package ru.hofftech.kafka.publisher.api;

import java.util.function.Function;
import lombok.RequiredArgsConstructor;

/**
 * Реализация {@link KafkaPayloadFactory}, использующая функции построения key и payload.
 *
 * @param <S> тип исходного объекта
 * @param <P> тип payload сообщения
 */
@RequiredArgsConstructor
public class FunctionalKafkaPayloadFactory<S, P> implements KafkaPayloadFactory<S, P> {

  /** Функция построения Kafka key. */
  private final Function<S, Object> keyExtractor;

  /** Функция построения payload сообщения. */
  private final Function<S, P> payloadMapper;

  /**
   * Строит key сообщения.
   *
   * @param source исходный объект
   * @return key сообщения; может быть {@code null}
   */
  @Override
  public Object buildKey(S source) {
    return keyExtractor.apply(source);
  }

  /**
   * Строит payload сообщения.
   *
   * @param source исходный объект
   * @return payload сообщения
   */
  @Override
  public P buildPayload(S source) {
    return payloadMapper.apply(source);
  }
}
