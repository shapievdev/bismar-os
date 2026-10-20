package pro.bismar.flink

import io.github.oshai.kotlinlogging.KotlinLogging
import pro.bismar.flink.jobs.CdcToIcebergJob
import pro.bismar.flink.jobs.OrderEnrichmentJob
import pro.bismar.flink.jobs.SalesAggregatesJob
import pro.bismar.flink.jobs.StockAnomaliesJob
import kotlin.system.exitProcess

private val LOG = KotlinLogging.logger {}

/**
 * Единая точка входа всех джоб.
 *
 * Один shadow jar на все джобы, а не четыре: иначе каждая джоба тянула бы
 * свою копию Iceberg-runtime и Confluent-сериализатора — это десятки
 * мегабайт на каждую и четыре набора relocate-правил, которые надо держать
 * синхронными.
 *
 * Запуск:
 *   flink run -c pro.bismar.flink.MainKt bismar-flink-jobs-all.jar <имя-джобы>
 */
fun main(args: Array<String>) {
    val jobName = args.firstOrNull()
    if (jobName == null) {
        System.err.println(
            """
            Не указано имя джобы.

            Использование:
              flink run -c pro.bismar.flink.MainKt bismar-flink-jobs-1.0.0-all.jar <джоба>

            Доступные джобы:
              sales-aggregates   оконные агрегаты продаж (1 мин и 1 ч) → ClickHouse
              order-enrichment   обогащение заказа справочниками → orders.enriched
              stock-anomalies    аномалии остатков → alerts.stock и ClickHouse
              cdc-to-iceberg     все топики cdc.* → таблицы bronze.* в Iceberg
            """.trimIndent(),
        )
        exitProcess(2)
    }

    LOG.info { "старт джобы «$jobName»" }

    when (jobName) {
        "sales-aggregates" -> {
            SalesAggregatesJob.run()
        }

        "order-enrichment" -> {
            OrderEnrichmentJob.run()
        }

        "stock-anomalies" -> {
            StockAnomaliesJob.run()
        }

        "cdc-to-iceberg" -> {
            CdcToIcebergJob.run()
        }

        else -> {
            System.err.println("Неизвестная джоба «$jobName». Запустите без аргументов, чтобы увидеть список.")
            exitProcess(2)
        }
    }
}
