package ru.hofftech.kafka.publisher.config;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.support.KafkaHeaderMapper;
import org.springframework.messaging.MessageHeaders;
import ru.hofftech.kafka.publisher.model.KafkaEnvelopeHeaders;

/** Конфигурация {@link KafkaHeaderMapper} для envelope headers. */
public class KafkaHeaderMapperConfig {

  /** Набор имен headers, публикуемых в Kafka и читаемых обратно. */
  private static final Set<String> OUTBOUND_HEADERS =
      Set.of(
          KafkaEnvelopeHeaders.SOURCE,
          KafkaEnvelopeHeaders.CREATED,
          KafkaEnvelopeHeaders.PAYLOAD_VERSION,
          KafkaEnvelopeHeaders.MESSAGE_ID,
          KafkaEnvelopeHeaders.TYPE,
          KafkaEnvelopeHeaders.EVENT_TYPE);

  /**
   * Создает mapper для Kafka binder.
   *
   * @return реализация {@link KafkaHeaderMapper}
   */
  public KafkaHeaderMapper kafkaBinderHeaderMapper() {
    return new KafkaHeaderMapper() {
      /**
       * Копирует разрешенные Spring headers в Kafka headers.
       *
       * @param headers исходные Spring headers
       * @param target целевые Kafka headers
       */
      @Override
      public void fromHeaders(MessageHeaders headers, Headers target) {
        for (String headerName : OUTBOUND_HEADERS) {
          Object value = headers.get(headerName);
          if (value != null) {
            target.add(headerName, String.valueOf(value).getBytes(StandardCharsets.UTF_8));
          }
        }
      }

      /**
       * Копирует разрешенные Kafka headers в Spring headers.
       *
       * @param source исходные Kafka headers
       * @param target целевая map Spring headers
       */
      @Override
      public void toHeaders(Headers source, Map<String, Object> target) {
        for (Header header : source) {
          String key = header.key();
          if (OUTBOUND_HEADERS.contains(key) && header.value() != null) {
            target.put(key, new String(header.value(), StandardCharsets.UTF_8));
          }
        }
      }
    };
  }
}
