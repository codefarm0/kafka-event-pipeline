package in.codefarm.notification_service.consumer;

import in.codefarm.notification_service.model.Notification;
import in.codefarm.notification_service.model.OrderEvent;
import in.codefarm.notification_service.repository.NotificationRepository;
import jakarta.transaction.Transactional;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
//import org.springframework.kafka.support.serializer.JsonSerializer;
//import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.concurrent.ExecutorService;

@Component
@Slf4j
public class OrderEventConsumer {

//    @KafkaListener(topics = "order_events", groupId = "notification-service-group")
//    public void consume(ConsumerRecord<Object, Object> event) {
//        log.info("Received order event: {}", event);
//        // Activate course logic here
//    }

//    JsonDeserializer

    private final NotificationRepository notificationRepository;
    private final ObjectMapper mapper;
    private final ExecutorService orderProcessingExecutor;
    private final KafkaTemplate<Object, Object> kafkaTemplate;

    public OrderEventConsumer(NotificationRepository notificationRepository, ObjectMapper mapper, ExecutorService orderProcessingExecutor, KafkaTemplate<Object, Object> kafkaTemplate) {
        this.notificationRepository = notificationRepository;
        this.mapper = mapper;
        this.orderProcessingExecutor = orderProcessingExecutor;
        this.kafkaTemplate = kafkaTemplate;
    }

    //    @KafkaListener(topics = "order_events", groupId = "notification-service-group-2", concurrency = "3")
//    @Transactional
    public void consume(String event1, Acknowledgment ack) {//9 - 3

        log.info("Received order event: {}", event1);
        OrderEvent event = mapper.readValue(event1, OrderEvent.class);
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        Notification notification = Notification.builder()
                .orderId(event.getId())
                .userId(event.getUserId())
                .courseId(event.getCourseId())
                .status("SENT")
                .processedAt(Instant.now())
                .build();

        notificationRepository.save(notification);
        log.info("Saved order event: {}", event.getId());
        ack.acknowledge();
        log.info("Acked order event: {}", event.getId());

        try {
            sendNotication(event.getCourseId(), event.getUserId());
            ack.acknowledge();
        } catch (TransientDownstreamException ex) {
            log.warn("Transient failure for orderId={}, routing to retry-5s", event.getCourseId(), ex);
            kafkaTemplate.send("order.events.retry-5s",
                    String.valueOf(event.getCourseId()), event1);
            ack.acknowledge(); // We handled it by moving it to retry
        } catch (Exception ex) {
            log.error("Unexpected failure for orderId={}, routing to DLQ", event.getCourseId(), ex);
            kafkaTemplate.send("order.events.dlq",
                    String.valueOf(event.getCourseId()), event1);
            ack.acknowledge();
        }
    }

    @RetryableTopic(
            attempts = "3",  // Retry 3 times
            backOff = @BackOff(delay = 1000, multiplier = 2.0),  // 1s, 2s, 4s delays
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            include = {RuntimeException.class}  // Retry on runtime exceptions
    ) // original(1) + retry(2)
    @KafkaListener(
            topics = "order_events",
            groupId = "notification-service-group-2",
            concurrency = "3"
    )
    @Transactional
    public void consume(String event1) throws Exception {

        OrderEvent event = mapper.readValue(event1, OrderEvent.class);

        Notification notification = Notification.builder()
                .orderId(event.getId())
                .userId(event.getUserId())
                .courseId(event.getCourseId())
                .status("SENT")
                .processedAt(Instant.now())
                .build();

        notificationRepository.save(notification);

        sendNotication(event.getCourseId(), event.getUserId());
    }

    private void sendNotication(Long courseId, Long userId) {
        // Simulate an unreliable downstream system ~30% of the time
//        if (Math.random() < 0.3) {
//            log.warn("Downstream system is slow/unavailable for course {}", userId);
//            throw new TransientDownstreamException("Downstream timeout");
//        }
        // Simulate some processing time
//        try {
//            Thread.sleep(500); // 0.5s
//        } catch (InterruptedException e) {
//            Thread.currentThread().interrupt();
//        }
        log.info("sent notification for user {}", userId);
    }

        @DltHandler
    public void handleDlt(
            String payload,
            @Header(KafkaHeaders.ORIGINAL_PARTITION) int partition,
            @Header(KafkaHeaders.ORIGINAL_TIMESTAMP) long timestamp,
            @Header(KafkaHeaders.ORIGINAL_TOPIC) String topic,
            @Header("retry_topic-attempts") int attempts,
         @Header("retry_topic-backoff-timestamp") String backOfftimestamp) {

        log.error("""
                        ❌ Moved to DLT
                        Topic      : {}
                        Partition  : {}
                        Timestamp  : {}
                        Attempts   : {}
                        Payload    : {}
                         backOfftimestamp    : {}
                        """,
                topic,
                partition,
                Instant.ofEpochMilli(timestamp),
                attempts,
                payload,
                backOfftimestamp
        );
    }
}
