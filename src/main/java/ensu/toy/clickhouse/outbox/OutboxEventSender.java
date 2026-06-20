package ensu.toy.clickhouse.outbox;

@FunctionalInterface
public interface OutboxEventSender {

    void send(OutboxEvent event) throws Exception;
}
