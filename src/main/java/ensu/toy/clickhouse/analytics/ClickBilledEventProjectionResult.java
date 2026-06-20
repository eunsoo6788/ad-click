package ensu.toy.clickhouse.analytics;

public record ClickBilledEventProjectionResult(
        String messageId,
        boolean processed
) {
}
