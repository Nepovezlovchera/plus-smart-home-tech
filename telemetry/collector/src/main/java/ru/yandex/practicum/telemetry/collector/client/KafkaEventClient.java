package ru.yandex.practicum.telemetry.collector.client;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.serializer.GeneralAvroSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

@Slf4j
@Component
public class KafkaEventClient {
    private final Producer<String, SpecificRecordBase> producer;
    private final String sensorTopic;
    private final String hubsTopic;

    public KafkaEventClient(@Value("${collector.kafka.bootstrap-servers}") String bootstrapServers,
                            @Value("${collector.kafka.topics.sensors}") String sensorTopic,
                            @Value("${collector.kafka.topics.hubs}") String hubsTopic) {
        this.sensorTopic = sensorTopic;
        this.hubsTopic = hubsTopic;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, GeneralAvroSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        this.producer = new KafkaProducer<>(props);
    }

    public void sendSensorEvent(String key, Instant timestamp, SpecificRecordBase value) {
        send(sensorTopic, key, timestamp, value);
    }

    public void sendHubEvent(String key, Instant timestamp, SpecificRecordBase value) {
        send(hubsTopic, key, timestamp, value);
    }

    private void send(String topic, String key, Instant timestamp, SpecificRecordBase value) {
        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), key, value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Не удалось отправить сообщение в топик {}, key={}", topic, key, exception);
            } else {
                log.debug("Сообщение отправлено: topic={}, partition={}, offset={}",
                        metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    @PreDestroy
    public void close() {
        producer.flush();
        producer.close(Duration.ofSeconds(10));
    }
}
