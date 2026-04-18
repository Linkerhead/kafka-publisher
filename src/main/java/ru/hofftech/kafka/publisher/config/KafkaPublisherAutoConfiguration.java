package ru.hofftech.kafka.publisher.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.support.KafkaHeaderMapper;
import ru.hofftech.kafka.publisher.service.KafkaPublisher;
import ru.hofftech.kafka.publisher.service.KafkaService;
import ru.hofftech.kafka.publisher.service.KafkaServiceImpl;

/** Автоконфигурация библиотеки publisher. */
@AutoConfiguration
@ConditionalOnClass(StreamBridge.class)
@EnableConfigurationProperties(KafkaPublisherProperties.class)
public class KafkaPublisherAutoConfiguration {

  /**
   * Создает бин транспортного сервиса публикации.
   *
   * @param streamBridge механизм отправки сообщений через Spring Cloud Stream
   * @param objectMapper сериализатор Kafka key
   * @param properties общие настройки publisher
   * @return реализация {@link KafkaService}
   */
  @Bean
  @ConditionalOnMissingBean
  public KafkaService kafkaService(
      StreamBridge streamBridge, ObjectMapper objectMapper, KafkaPublisherProperties properties) {
    return new KafkaServiceImpl(streamBridge, objectMapper, properties);
  }

  /**
   * Создает бин фасадного publisher.
   *
   * @param kafkaService транспортный сервис отправки
   * @param properties общие настройки publisher
   * @return бин {@link KafkaPublisher}
   */
  @Bean
  @ConditionalOnMissingBean
  public KafkaPublisher kafkaPublisher(
      KafkaService kafkaService, KafkaPublisherProperties properties) {
    return new KafkaPublisher(kafkaService, properties);
  }

  /**
   * Создает KafkaHeaderMapper для binder.
   *
   * @return бин {@link KafkaHeaderMapper}
   */
  @Bean(name = "kafkaBinderHeaderMapper")
  @ConditionalOnMissingBean(name = "kafkaBinderHeaderMapper")
  public KafkaHeaderMapper kafkaBinderHeaderMapper() {
    return new KafkaHeaderMapperConfig().kafkaBinderHeaderMapper();
  }
}
