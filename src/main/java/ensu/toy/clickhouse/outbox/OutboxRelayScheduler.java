package ensu.toy.clickhouse.outbox;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "click-house.outbox.relay", name = "enabled", havingValue = "true")
public class OutboxRelayScheduler {

    private final OutboxEventRelay relay;
    private final int batchSize;

    public OutboxRelayScheduler(
            OutboxEventRelay relay,
            @Value("${click-house.outbox.relay.batch-size:100}") int batchSize
    ) {
        this.relay = relay;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${click-house.outbox.relay.fixed-delay:5000}")
    public void publishReadyEvents() {
        relay.publishReadyEvents(batchSize);
    }
}
