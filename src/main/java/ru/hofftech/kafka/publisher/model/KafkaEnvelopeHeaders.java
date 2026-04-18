package ru.hofftech.kafka.publisher.model;

import lombok.experimental.UtilityClass;
import org.springframework.kafka.support.KafkaHeaders;

@UtilityClass
public class KafkaEnvelopeHeaders {

    public static final String SOURCE = "source";
    public static final String CREATED = "created";
    public static final String PAYLOAD_VERSION = "payloadVersion";
    public static final String MESSAGE_ID = "messageId";
    public static final String TYPE = "type";
    public static final String EVENT_TYPE = "eventType";

    public static final String KEY = KafkaHeaders.KEY;
}