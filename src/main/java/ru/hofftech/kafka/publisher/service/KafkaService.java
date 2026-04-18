package ru.hofftech.kafka.publisher.service;

import ru.hofftech.kafka.publisher.model.KafkaMessage;

public interface KafkaService {
    void sendMessage(String bindingName, KafkaMessage<?> message);
}