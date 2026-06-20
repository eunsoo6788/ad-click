package ensu.toy.clickhouse.outbox;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class OutboxEventRelay {

    private final OutboxEventRepository repository;
    private final ObjectProvider<OutboxEventSender> senderProvider;
    private final Clock clock;

    @Autowired
    public OutboxEventRelay(
            OutboxEventRepository repository,
            ObjectProvider<OutboxEventSender> senderProvider
    ) {
        this(repository, senderProvider, Clock.systemUTC());
    }

    OutboxEventRelay(
            OutboxEventRepository repository,
            ObjectProvider<OutboxEventSender> senderProvider,
            Clock clock
    ) {
        this.repository = repository;
        this.senderProvider = senderProvider;
        this.clock = clock;
    }

    public OutboxRelayResult publishReadyEvents(int limit) {
        if (limit <= 0) {
            return new OutboxRelayResult(0, 0, 0);
        }

        OutboxEventSender sender = senderProvider.getIfAvailable();
        if (sender == null) {
            throw new IllegalStateException("OutboxEventSender bean is required to publish outbox events");
        }

        int attempted = 0;
        int published = 0;
        int failed = 0;

        for (OutboxEvent event : repository.findReadyToPublish(limit)) {
            attempted++;
            try {
                sender.send(event);
                repository.markPublished(event.id(), Instant.now(clock));
                published++;
            } catch (Exception ex) {
                repository.markFailed(event.id(), Objects.toString(ex.getMessage(), ex.getClass().getName()));
                failed++;
            }
        }

        return new OutboxRelayResult(attempted, published, failed);
    }
}
