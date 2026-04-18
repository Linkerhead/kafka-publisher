package ru.hofftech.kafka.publisher.config;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "hoff.kafka.publisher")
public class KafkaPublisherProperties {

    @NotBlank
    private String source;

    @NotBlank
    private String payloadVersion = "1.0.0";

    @NotBlank
    private String type = "JSON";
}