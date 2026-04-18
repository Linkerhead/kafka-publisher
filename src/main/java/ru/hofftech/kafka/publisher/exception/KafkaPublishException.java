package ru.hofftech.kafka.publisher.exception;

/**
 * Базовое исключение библиотеки публикации Kafka-сообщений.
 *
 * <p>Используется для ошибок: - валидации параметров публикации; - построения сообщения; -
 * сериализации key; - отправки сообщения в обычном режиме.
 */
public class KafkaPublishException extends RuntimeException {

  /**
   * Создает исключение с текстом ошибки.
   *
   * @param message текст ошибки
   */
  public KafkaPublishException(String message) {
    super(message);
  }

  /**
   * Создает исключение с текстом ошибки и исходной причиной.
   *
   * @param message текст ошибки
   * @param cause исходное исключение
   */
  public KafkaPublishException(String message, Throwable cause) {
    super(message, cause);
  }
}
