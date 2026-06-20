package ensu.toy.clickhouse.analytics;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "click-house.analytics.kafka", name = "enabled", havingValue = "true")
public class ClickBilledKafkaListener {

    private final ClickBilledEventProjectionService projectionService;

    public ClickBilledKafkaListener(ClickBilledEventProjectionService projectionService) {
        this.projectionService = projectionService;
    }

    @KafkaListener(
            topics = "${click-house.analytics.kafka.topic.click-billed:click-billed-events}",
            groupId = "${spring.kafka.consumer.group-id:click-house-analytics}"
    )
    public void onMessage(String messageJson) {
        projectionService.project(messageJson);
    }
}
