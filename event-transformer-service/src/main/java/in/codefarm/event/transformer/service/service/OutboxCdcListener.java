package in.codefarm.event.transformer.service.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Component
public class OutboxCdcListener {

    private static final Logger log = LoggerFactory.getLogger(OutboxCdcListener.class);
    private static final String CDC_TOPIC = "mysql-server.inventory.outbox_events";
    private static final String ORDER_EVENTS_TOPIC = "order_events";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public OutboxCdcListener(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = CDC_TOPIC, groupId = "event-transformer-group")
    public void handleCdc(String message,
                          @Header(KafkaHeaders.OFFSET) long offset,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) throws JsonProcessingException {

        log.info("processing message from partition={}, offset={}, payload - {}", partition, offset, message);
        // ... use 'message' as before
        if(message == null){
            log.info("message is null, returning");
            return;
        }
        JsonNode root = objectMapper.readTree(message);


        /**
         * c	CREATE / INSERT
         * u	UPDATE
         * d	DELETE
         * r	READ (snapshot)
         */
        if(!root.get("__op").asString().equals("c")){
            log.info("operation type is not create so ignoring..");
            return ;
        }
        String aggregateType = root.get("aggregate_type").asText();
        if (!"ORDER".equals(aggregateType)) {
            // in case you add other aggregates later
            log.info("Aggregate type is different from 'ORDER' partition={}, offset={}", partition, offset);
            return;
        }

        String eventType = root.get("type").asText();
        String payloadJson = root.get("payload").asText(); // JSON-as-string

        JsonNode payload = objectMapper.readTree(payloadJson);

        // Build clean business event
        ObjectNode cleanEvent = objectMapper.createObjectNode();
        cleanEvent.put("eventType", eventType); // optional, consumers can ignore
        cleanEvent.setAll((ObjectNode) payload); // orderId, userId, courseId, status
        cleanEvent.put("source", "event-transformation"); // optional, consumers can ignore

        String key = payload.get("id").asText();
        String value = objectMapper.writeValueAsString(cleanEvent);

        kafkaTemplate.send(ORDER_EVENTS_TOPIC, key, value);

        log.info("Transformed CDC outbox event into order_events: key={}, value={}", key, value);
    }
}