package ensu.toy.clickhouse.outbox;

public record OutboxRelayResult(
        int attempted,
        int published,
        int failed
) {
}
