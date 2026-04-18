package ru.hofftech.kafka.publisher.config;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Настройки publisher, загружаемые из конфигурации приложения.
 *
 * <p>Prefix: {@code hoff.kafka.publisher}
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "hoff.kafka.publisher")
public class KafkaPublisherProperties {

  /** Значение header {@code source}. */
  @NotBlank private String source;

  /** Значение header {@code payloadVersion}. */
  @NotBlank private String payloadVersion = "1.0.0";

  /** Значение header {@code type}. */
  @NotBlank private String type = "JSON";
}
