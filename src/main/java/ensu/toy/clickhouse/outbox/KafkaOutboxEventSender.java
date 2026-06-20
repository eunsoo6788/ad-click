package ensu.toy.clickhouse.outbox;

import java.util.concurrent.ExecutionException;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "click-house.outbox.kafka", name = "enabled", havingValue = "true")
public class KafkaOutboxEventSender implements OutboxEventSender {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String defaultTopic;
    private final String clickBilledTopic;
    private final String clickBillingRequestedTopic;

    public KafkaOutboxEventSender(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${click-house.outbox.kafka.topic.default:outbox-events}") String defaultTopic,
            @Value("${click-house.outbox.kafka.topic.click-billed:click-billed-events}") String clickBilledTopic,
            @Value("${click-house.outbox.kafka.topic.click-billing-requested:click-billing-requested-events}") String clickBillingRequestedTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.defaultTopic = defaultTopic;
        this.clickBilledTopic = clickBilledTopic;
        this.clickBillingRequestedTopic = clickBillingRequestedTopic;
    }

    @Override
    public void send(OutboxEvent event) throws Exception {
        String topic = topicFor(event);
        String key = event.aggregateId();
        try {
            kafkaTemplate.send(topic, key, event.messageJson()).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw ex;
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Failed to publish outbox event " + event.id() + " to Kafka", ex.getCause());
        }
    }

    private String topicFor(OutboxEvent event) {
        if ("CLICK_BILLED".equals(event.eventType())) {
            return clickBilledTopic;
        }
        if ("CLICK_BILLING_REQUESTED".equals(event.eventType())) {
            return clickBillingRequestedTopic;
        }
        if (event.topic() != null && !event.topic().isBlank()) {
            return event.topic();
        }
        return defaultTopic;
    }
}
