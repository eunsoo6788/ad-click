package ensu.toy.clickhouse.shadow;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "click-house.shadow.kafka", name = "enabled", havingValue = "true")
public class AsyncShadowBillingKafkaListener {

    private final AsyncShadowBillingService shadowBillingService;

    public AsyncShadowBillingKafkaListener(AsyncShadowBillingService shadowBillingService) {
        this.shadowBillingService = shadowBillingService;
    }

    @KafkaListener(
            topics = "${click-house.shadow.kafka.topic.click-billing-requested:click-billing-requested-events}",
            groupId = "click-house-shadow-billing"
    )
    public void onMessage(String messageJson) {
        shadowBillingService.project(messageJson);
    }
}
