package in.codefarm.notification_service.consumer;

import in.codefarm.notification_service.model.OrderEvent;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

//@Component
@Slf4j
@AllArgsConstructor
public class Retry5sOrderEventConsumer {

private final KafkaTemplate<String, String> kafkaTemplate;
private final ObjectMapper objectMapper;

    @KafkaListener(
        topics = "order.events.retry-5s",
        groupId = "course-service-retry-5s"
    )
    public void consume(String event1, Acknowledgment ack) {
        OrderEvent event = objectMapper.readValue(event1, OrderEvent.class);
        try {

            // Backoff
            Thread.sleep(5000);
            sendNotication(event.getCourseId(), event.getUserId());
            ack.acknowledge();
        } catch (TransientDownstreamException ex) {
            log.warn("Still failing after 5s, routing to retry-30s for orderId={}", event.getCourseId(), ex);
            kafkaTemplate.send("order.events.retry-30s",
                    String.valueOf(event.getCourseId()), objectMapper.writeValueAsString(event));
            ack.acknowledge();
        }catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (Exception ex) {
            log.error("Unexpected failure in 5s retry, routing to DLQ for orderId={}", event.getCourseId(), ex);
            kafkaTemplate.send("order.events.dlq",
                    String.valueOf(event.getCourseId()), objectMapper.writeValueAsString(event));
            ack.acknowledge();
        }
    }
    private void sendNotication(Long courseId, Long userId) {
        // Simulate an unreliable downstream system ~30% of the time
        if (Math.random() < 0.3) {
            log.warn("Downstream system is slow/unavailable for course {}", courseId);
            throw new TransientDownstreamException("Downstream timeout");
        }
        // Simulate some processing time
        try {
            Thread.sleep(500); // 0.5s
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("sent notification for user {}", userId);
    }
}