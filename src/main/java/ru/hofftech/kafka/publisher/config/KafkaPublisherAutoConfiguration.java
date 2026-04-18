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

@AutoConfiguration
@ConditionalOnClass(StreamBridge.class)
@EnableConfigurationProperties(KafkaPublisherProperties.class)
public class KafkaPublisherAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public KafkaService kafkaService(
            StreamBridge streamBridge,
            ObjectMapper objectMapper,
            KafkaPublisherProperties properties
    ) {
        return new KafkaServiceImpl(streamBridge, objectMapper, properties);
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaPublisher kafkaPublisher(
            KafkaService kafkaService,
            KafkaPublisherProperties properties
    ) {
        return new KafkaPublisher(kafkaService, properties);
    }

    @Bean(name = "kafkaBinderHeaderMapper")
    @ConditionalOnMissingBean(name = "kafkaBinderHeaderMapper")
    public KafkaHeaderMapper kafkaBinderHeaderMapper() {
        return new KafkaHeaderMapperConfig().kafkaBinderHeaderMapper();
    }
}