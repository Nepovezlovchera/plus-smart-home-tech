package ru.yandex.practicum.telemetry.collector.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.telemetry.collector.client.KafkaEventClient;
import ru.yandex.practicum.telemetry.collector.mapper.hub.HubEventMapper;
import ru.yandex.practicum.telemetry.collector.mapper.sensor.SensorEventMapper;
import ru.yandex.practicum.telemetry.collector.model.hub.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.sensor.SensorEvent;

@Service
@RequiredArgsConstructor
public class EventService {
    private final KafkaEventClient kafkaClient;
    private final SensorEventMapper sensorEventMapper;
    private final HubEventMapper hubEventMapper;

    public void collectSensorEvent(SensorEvent event) {
        kafkaClient.sendSensorEvent(event.getHubId(), event.getTimestamp(), sensorEventMapper.toAvro(event));
    }

    public void collectHubEvent(HubEvent event) {
        kafkaClient.sendHubEvent(event.getHubId(), event.getTimestamp(), hubEventMapper.toAvro(event));
    }
}