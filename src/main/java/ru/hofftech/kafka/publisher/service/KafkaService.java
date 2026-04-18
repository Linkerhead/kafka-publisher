package ru.hofftech.kafka.publisher.service;

import ru.hofftech.kafka.publisher.exception.KafkaPublishSyncException;
import ru.hofftech.kafka.publisher.model.KafkaMessage;

/** Контракт транспортного сервиса отправки Kafka-сообщений. */
public interface KafkaService {

  /**
   * Отправляет сообщение в обычном режиме.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param message внутренняя модель сообщения
   */
  void sendMessage(String bindingName, KafkaMessage<?> message);

  /**
   * Отправляет сообщение в синхронном режиме.
   *
   * <p>Для корректной работы binding должен быть настроен с включенным sync-режимом на стороне
   * binder configuration.
   *
   * @param bindingName имя output-binding Spring Cloud Stream
   * @param message внутренняя модель сообщения
   * @throws KafkaPublishSyncException если отправка завершилась ошибкой
   */
  void sendMessageSync(String bindingName, KafkaMessage<?> message)
      throws KafkaPublishSyncException;
}
