package ensu.toy.clickhouse.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@ConditionalOnProperty(prefix = "click-house.outbox.relay", name = "enabled", havingValue = "true")
class OutboxRelaySchedulingConfiguration {
}
