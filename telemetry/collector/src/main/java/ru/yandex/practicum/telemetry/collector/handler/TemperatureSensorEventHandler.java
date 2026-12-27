package ru.yandex.practicum.telemetry.collector.handler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.collector.client.KafkaEventClient;

import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class TemperatureSensorEventHandler implements SensorEventHandler {

    private final KafkaEventClient kafkaEventClient;

    @Override
    public SensorEventProto.PayloadCase getMessageType() {
        return SensorEventProto.PayloadCase.TEMPERATURE_SENSOR_PROTO;
    }

    @Override
    public void handle(SensorEventProto event) {
        if (event.getPayloadCase() != SensorEventProto.PayloadCase.TEMPERATURE_SENSOR_PROTO) {
            log.warn("Ожидался TEMPERATURE_SENSOR_PROTO, но получен {}", event.getPayloadCase());
            return;
        }

        TemperatureSensorProto tempData = event.getTemperatureSensorProto();

        Instant timestamp = Instant.ofEpochSecond(
                event.getTimestamp().getSeconds(),
                event.getTimestamp().getNanos()
        );

        TemperatureSensorAvro payload = TemperatureSensorAvro.newBuilder()
                .setTemperatureC(tempData.getTemperatureC())
                .setTemperatureF(tempData.getTemperatureF())
                .build();

        SensorEventAvro avroEvent = SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();

        log.info("Обработка температуры: {}°C ({}°F) для датчика {}",
                tempData.getTemperatureC(),
                tempData.getTemperatureF(),
                event.getId());

        kafkaEventClient.sendSensorEvent(event.getHubId(), timestamp, avroEvent);
    }
}