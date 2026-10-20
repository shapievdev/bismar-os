package pro.bismar.flink.serde

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import pro.bismar.flink.jobs.StockAnomaliesJob

/**
 * JSON алерта пишется вручную (см. AlertJson) — значит, его нужно проверить:
 * ошибка в экранировании превратилась бы в невалидный JSON у всех
 * потребителей топика alerts.stock сразу.
 */
class AlertJsonTest {
    private fun alert(
        message: String = "остаток упал",
        sku: String = "SKU-000001",
        days: Double = 3.5,
    ) = StockAnomaliesJob.StockAlert(
        eventId = "11111111-2222-3333-4444-555555555555",
        occurredAtMillis = 1_760_000_000_000,
        kind = "STOCK_ALERT_KIND_SHARP_DROP",
        severity = "ALERT_SEVERITY_WARNING",
        sku = sku,
        warehouseId = "WH-001",
        quantity = 42,
        delta = -100,
        daysToRunout = days,
        salesVelocityPerDay = 12.25,
        message = message,
    )

    @Test
    fun `кодирует все поля`() {
        val json = AlertJson.encode(alert())

        assertThat(json)
            .startsWith("{")
            .endsWith("}")
            .contains("\"event_id\":\"11111111-2222-3333-4444-555555555555\"")
            .contains("\"occurred_at_ms\":1760000000000")
            .contains("\"kind\":\"STOCK_ALERT_KIND_SHARP_DROP\"")
            .contains("\"sku\":\"SKU-000001\"")
            .contains("\"quantity\":42")
            .contains("\"delta\":-100")
            .contains("\"sales_velocity_per_day\":12.25")
    }

    @Test
    fun `экранирует кавычки и переводы строк в сообщении`() {
        val json =
            AlertJson.encode(
                alert(message = "товар \"Болт M8\"\nостаток\tупал"),
            )

        assertThat(json).contains("\\\"Болт M8\\\"")
        assertThat(json).contains("\\n")
        assertThat(json).contains("\\t")
        // Непосредственный перевод строки сделал бы JSON невалидным.
        assertThat(json).doesNotContain("\n")
    }

    @Test
    fun `дробные числа пишутся с точкой независимо от локали`() {
        // В русской локали String.format дал бы запятую и сломал JSON.
        val previous = java.util.Locale.getDefault()
        try {
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("ru-RU"))
            val json = AlertJson.encode(alert(days = 1.5))
            assertThat(json).contains("\"days_to_runout\":1.5")
            assertThat(json).doesNotContain("1,5")
        } finally {
            java.util.Locale.setDefault(previous)
        }
    }

    @Test
    fun `кириллица остаётся как есть`() {
        val json = AlertJson.encode(alert(message = "закончится через 3 дня"))
        assertThat(json).contains("закончится через 3 дня")
    }
}
