package com.example.anomaly.config;

import com.example.anomaly.model.ScoredEvent;
import com.example.anomaly.model.TransactionEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

@Configuration
@EnableKafka
public class KafkaConfig {

    @Bean(name = "rawTransactionsTopic")
    public String rawTransactionsTopic(
            @Value("${app.kafka.topics.raw-transactions}") String topic) {
        return topic;
    }

    @Bean(name = "anomalyResultsTopic")
    public String anomalyResultsTopic(
            @Value("${app.kafka.topics.anomaly-results}") String topic) {
        return topic;
    }

    @Bean
    public ProducerFactory<String, TransactionEvent> transactionEventProducerFactory(
            KafkaProperties kafkaProperties, ObjectMapper objectMapper) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        return new DefaultKafkaProducerFactory<>(
                config, new StringSerializer(), new JsonSerializer<>(objectMapper));
    }

    @Bean
    public ProducerFactory<String, ScoredEvent> scoredEventProducerFactory(
            KafkaProperties kafkaProperties, ObjectMapper objectMapper) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        return new DefaultKafkaProducerFactory<>(
                config, new StringSerializer(), new JsonSerializer<>(objectMapper));
    }

    @Bean
    public KafkaTemplate<String, TransactionEvent> transactionEventKafkaTemplate(
            ProducerFactory<String, TransactionEvent> factory) {
        return new KafkaTemplate<>(factory);
    }

    @Bean
    public KafkaTemplate<String, ScoredEvent> scoredEventKafkaTemplate(
            ProducerFactory<String, ScoredEvent> factory) {
        return new KafkaTemplate<>(factory);
    }

    @Bean
    public ConsumerFactory<String, TransactionEvent> transactionEventConsumerFactory(
            KafkaProperties kafkaProperties, ObjectMapper objectMapper) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        JsonDeserializer<TransactionEvent> valueDeserializer =
                new JsonDeserializer<>(TransactionEvent.class, objectMapper, false);
        valueDeserializer.addTrustedPackages("com.example.anomaly.model", "java.util", "java.time");
        return new DefaultKafkaConsumerFactory<>(
                config, new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConsumerFactory<String, ScoredEvent> scoredEventConsumerFactory(
            KafkaProperties kafkaProperties, ObjectMapper objectMapper) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        JsonDeserializer<ScoredEvent> valueDeserializer =
                new JsonDeserializer<>(ScoredEvent.class, objectMapper, false);
        valueDeserializer.addTrustedPackages("com.example.anomaly.model", "java.util", "java.time");
        return new DefaultKafkaConsumerFactory<>(
                config, new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, TransactionEvent>
            rawTransactionKafkaListenerContainerFactory(
                    ConsumerFactory<String, TransactionEvent> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, TransactionEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, ScoredEvent>
            anomalyResultKafkaListenerContainerFactory(
                    ConsumerFactory<String, ScoredEvent> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, ScoredEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        return factory;
    }
}
