package in.codefarm.order.service.scheduler;

import in.codefarm.order.service.domain.OutboxEvent;
import in.codefarm.order.service.repository.OutboxEventRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

@Component
@Slf4j
public class OutboxPublisher {

private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    public OutboxPublisher(OutboxEventRepository outboxEventRepository,
                           KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
    }
    @Scheduled(fixedDelay = 10000) // every 10 second
    public void publishNewEvents() {
        List<OutboxEvent> events = outboxEventRepository
                .findTop100ByStatusOrderByCreatedAtAsc("NEW");
        for (OutboxEvent event : events) {
            try {
                kafkaTemplate.send("order_events",
                        String.valueOf(event.getAggregateId()),
                        event.getPayload());
                event.setStatus("SENT");
                event.setSentAt(Instant.now());
                outboxEventRepository.save(event);
            } catch (Exception ex) {
                log.error("Failed to publish outbox event id={}", event.getId(), ex);
                // Leave status as NEW so we can retry on next run
            }
        }
    }
}