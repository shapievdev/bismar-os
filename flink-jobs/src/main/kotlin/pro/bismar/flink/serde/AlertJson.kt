package pro.bismar.flink.serde

import pro.bismar.flink.jobs.StockAnomaliesJob

/**
 * Сериализация алерта в JSON.
 *
 * Руками, а не через Jackson: единственное, что здесь нужно, — предсказуемый
 * порядок полей и экранирование строк. Тянуть ещё одну библиотеку в shadow jar
 * ради одного объекта на 11 полей — плохая сделка, особенно с учётом
 * relocate-правил, которые пришлось бы для неё добавить.
 */
object AlertJson {
    fun encode(a: StockAnomaliesJob.StockAlert): String =
        buildString {
            append('{')
            field("event_id", a.eventId)
            append(',')
            field("occurred_at_ms", a.occurredAtMillis)
            append(',')
            field("kind", a.kind)
            append(',')
            field("severity", a.severity)
            append(',')
            field("sku", a.sku)
            append(',')
            field("warehouse_id", a.warehouseId)
            append(',')
            field("quantity", a.quantity)
            append(',')
            field("delta", a.delta)
            append(',')
            field("days_to_runout", a.daysToRunout)
            append(',')
            field("sales_velocity_per_day", a.salesVelocityPerDay)
            append(',')
            field("message", a.message)
            append('}')
        }

    private fun StringBuilder.field(
        name: String,
        value: String,
    ) {
        append('"')
            .append(name)
            .append("\":\"")
            .append(escape(value))
            .append('"')
    }

    private fun StringBuilder.field(
        name: String,
        value: Long,
    ) {
        append('"').append(name).append("\":").append(value)
    }

    private fun StringBuilder.field(
        name: String,
        value: Double,
    ) {
        // %s на Double даёт локаль-независимое представление; String.format
        // с запятой в русской локали сломал бы JSON.
        append('"').append(name).append("\":").append(value.toString())
    }

    private fun escape(s: String): String =
        buildString(s.length + 8) {
            for (ch in s) {
                when (ch) {
                    '"' -> {
                        append("\\\"")
                    }

                    '\\' -> {
                        append("\\\\")
                    }

                    '\n' -> {
                        append("\\n")
                    }

                    '\r' -> {
                        append("\\r")
                    }

                    '\t' -> {
                        append("\\t")
                    }

                    else -> {
                        if (ch < ' ') {
                            append("\\u").append("%04x".format(ch.code))
                        } else {
                            append(ch)
                        }
                    }
                }
            }
        }
}
