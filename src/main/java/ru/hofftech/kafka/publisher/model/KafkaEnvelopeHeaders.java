package ru.hofftech.kafka.publisher.model;

import lombok.experimental.UtilityClass;
import org.springframework.kafka.support.KafkaHeaders;

/** Константы имен headers, используемых библиотекой при публикации Kafka-сообщений. */
@UtilityClass
public class KafkaEnvelopeHeaders {

  /** Header источника события. */
  public static final String SOURCE = "source";

  /** Header времени создания сообщения. */
  public static final String CREATED = "created";

  /** Header версии payload. */
  public static final String PAYLOAD_VERSION = "payloadVersion";

  /** Header уникального идентификатора сообщения. */
  public static final String MESSAGE_ID = "messageId";

  /** Header типа payload. */
  public static final String TYPE = "type";

  /** Header бизнес-типа события. */
  public static final String EVENT_TYPE = "eventType";

  /** Header Kafka key. */
  public static final String KEY = KafkaHeaders.KEY;
}
