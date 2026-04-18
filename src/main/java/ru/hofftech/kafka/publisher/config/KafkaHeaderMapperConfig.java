package ru.hofftech.kafka.publisher.config;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.support.KafkaHeaderMapper;
import org.springframework.messaging.MessageHeaders;
import ru.hofftech.kafka.publisher.model.KafkaEnvelopeHeaders;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

public class KafkaHeaderMapperConfig {

    private static final Set<String> OUTBOUND_HEADERS = Set.of(
            KafkaEnvelopeHeaders.SOURCE,
            KafkaEnvelopeHeaders.CREATED,
            KafkaEnvelopeHeaders.PAYLOAD_VERSION,
            KafkaEnvelopeHeaders.MESSAGE_ID,
            KafkaEnvelopeHeaders.TYPE,
            KafkaEnvelopeHeaders.EVENT_TYPE
    );

    public KafkaHeaderMapper kafkaBinderHeaderMapper() {
        return new KafkaHeaderMapper() {
            @Override
            public void fromHeaders(MessageHeaders headers, Headers target) {
                for (String headerName : OUTBOUND_HEADERS) {
                    Object value = headers.get(headerName);
                    if (value != null) {
                        target.add(headerName, String.valueOf(value).getBytes(StandardCharsets.UTF_8));
                    }
                }
            }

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