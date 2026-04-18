package ru.hofftech.kafka.publisher.exception;

/**
 * Исключение синхронной публикации Kafka-сообщения.
 *
 * <p>Используется в сценариях, где вызывающая сторона ожидает подтверждение отправки и должна
 * откатить транзакцию при ошибке публикации.
 */
public class KafkaPublishSyncException extends KafkaPublishException {

  /**
   * Создает исключение с текстом ошибки.
   *
   * @param message текст ошибки
   */
  public KafkaPublishSyncException(String message) {
    super(message);
  }

  /**
   * Создает исключение с текстом ошибки и исходной причиной.
   *
   * @param message текст ошибки
   * @param cause исходное исключение
   */
  public KafkaPublishSyncException(String message, Throwable cause) {
    super(message, cause);
  }
}
