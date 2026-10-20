package pro.bismar.flink.jobs

import com.google.protobuf.DynamicMessage
import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.functions.FlatMapFunction
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import pro.bismar.flink.Config
import pro.bismar.flink.serde.OrderCreated
import pro.bismar.flink.serde.ProtobufDeserializationSchema
import pro.bismar.flink.sink.ClickHouseSink
import java.sql.Timestamp
import java.time.Duration

private val LOG = KotlinLogging.logger {}

/**
 * Оконные агрегаты продаж: 1 минута и 1 час по категориям и регионам.
 *
 * Почему это Flink, а не materialized view в ClickHouse: окно по времени
 * СОБЫТИЯ, а не по времени вставки. Заказ, созданный в 11:59 и доехавший
 * в 12:01, должен попасть в минутное окно 11:59 — ClickHouse так не умеет,
 * он видит только момент вставки.
 *
 * Watermark с запасом 30 секунд: события приходят через outbox и Debezium,
 * и порядок внутри партиции сохраняется, но между партициями возможен
 * разброс. 30 с — компромисс между полнотой окна и задержкой результата.
 */
object SalesAggregatesJob {
    private const val JOB_NAME = "sales-aggregates"
    private const val OUT_OF_ORDERNESS_SECONDS = 30L

    /** Строка агрегата, которая уходит в ClickHouse. */
    data class Aggregate(
        val windowStartMillis: Long,
        val windowEndMillis: Long,
        val category: String,
        val region: String,
        val ordersCount: Long,
        val revenueMinor: Long,
        val marginMinor: Long,
    )

    /** Ключ группировки: категория и регион. */
    private data class Key(
        val category: String,
        val region: String,
    )

    /** Вклад одной позиции заказа в агрегат. */
    private data class Contribution(
        val key: Key,
        val orderId: String,
        val revenueMinor: Long,
        val marginMinor: Long,
        val eventTimeMillis: Long,
    )

    fun run() {
        val env = Config.environment(JOB_NAME)

        val source =
            KafkaSource
                .builder<DynamicMessage>()
                .setBootstrapServers(Config.kafkaBootstrap)
                .setTopics(Config.TOPIC_ORDER_EVENTS)
                .setGroupId("flink-$JOB_NAME")
                // Чекпоинты Flink хранят смещения сами; committedOffsets нужен
                // только для первого запуска и для наблюдаемости лага в Kafka UI.
                .setStartingOffsets(
                    OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST,
                    ),
                ).setValueOnlyDeserializer(
                    ProtobufDeserializationSchema(
                        Config.schemaRegistryUrl,
                        "${Config.TOPIC_ORDER_EVENTS}-value",
                    ),
                ).build()

        val events: DataStream<DynamicMessage> =
            env
                .fromSource(
                    source,
                    WatermarkStrategy
                        .forBoundedOutOfOrderness<DynamicMessage>(
                            Duration.ofSeconds(OUT_OF_ORDERNESS_SECONDS),
                        ).withTimestampAssigner { message, _ ->
                            // Время события берётся из конверта, а не из метки
                            // Kafka: метка Kafka — это момент публикации
                            // Debezium, который может отстать от момента заказа.
                            pro.bismar.flink.serde.EventMeta
                                .from(message)
                                .occurredAtMillis
                        }
                        // Если в партиции нет событий, её watermark не двигается
                        // и окна не закрываются. На 6 партициях и редком потоке
                        // это наблюдается постоянно, поэтому idleness обязателен.
                        .withIdleness(Duration.ofMinutes(1)),
                    "orders-events",
                ).name("source: ${Config.TOPIC_ORDER_EVENTS}")
                .uid("source-orders-events")

        // Раскладываем заказ на позиции: агрегат считается по категориям,
        // а категория есть у позиции, а не у заказа.
        val contributions: DataStream<Contribution> =
            events
                .flatMap(
                    FlatMapFunction<DynamicMessage, Contribution> { message, out ->
                        if (!OrderCreated.isOrderCreated(message)) return@FlatMapFunction
                        val order = OrderCreated.from(message)
                        for (line in order.lines) {
                            out.collect(
                                Contribution(
                                    key =
                                        Key(
                                            category = line.category.ifBlank { "без категории" },
                                            region = order.region.ifBlank { "без региона" },
                                        ),
                                    orderId = order.orderId,
                                    revenueMinor = line.revenueMinor,
                                    marginMinor = line.marginMinor,
                                    eventTimeMillis = order.meta.occurredAtMillis,
                                ),
                            )
                        }
                    },
                ).name("explode order lines")
                .uid("explode-order-lines")
                .returns(Contribution::class.java)

        // Две независимые ветви вместо одной с ре-агрегацией: часовое окно
        // из минутных пришлось бы собирать на уже схлопнутых счётчиках
        // уникальных заказов, а число уникальных заказов так не складывается.
        //
        // Окно задаётся java.time.Duration: класс
        // org.apache.flink.streaming.api.windowing.time.Time удалён в Flink 2.x.
        writeAggregates(contributions, Duration.ofMinutes(1), "marts.sales_1m", "1m")
        writeAggregates(contributions, Duration.ofHours(1), "marts.sales_1h", "1h")

        LOG.info { "запускаю джобу $JOB_NAME" }
        env.execute(JOB_NAME)
    }

    private fun writeAggregates(
        contributions: DataStream<Contribution>,
        windowSize: Duration,
        table: String,
        label: String,
    ) {
        val aggregates: DataStream<Aggregate> =
            contributions
                .keyBy { it.key }
                .window(TumblingEventTimeWindows.of(windowSize))
                .aggregate(SalesAggregator(), WindowLabeler())
                .name("aggregate $label")
                .uid("aggregate-$label")

        val insertSql =
            """
            INSERT INTO $table
                (window_start, window_end, category, region,
                 orders_count, revenue_minor, margin_minor, version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent()

        aggregates
            .sinkTo(
                ClickHouseSink(
                    jdbcUrl = Config.clickhouseUrl,
                    user = Config.clickhouseUser,
                    password = Config.clickhousePassword,
                    insertSql = insertSql,
                    batchSize = 200,
                    binder =
                        ClickHouseSink.StatementBinder { stmt, agg ->
                            stmt.setTimestamp(1, Timestamp(agg.windowStartMillis))
                            stmt.setTimestamp(2, Timestamp(agg.windowEndMillis))
                            stmt.setString(3, agg.category)
                            stmt.setString(4, agg.region)
                            stmt.setLong(5, agg.ordersCount)
                            stmt.setLong(6, agg.revenueMinor)
                            stmt.setLong(7, agg.marginMinor)
                            // Версия — конец окна. Пересчёт того же окна после
                            // восстановления даёт ту же версию, и
                            // ReplacingMergeTree схлопывает дубль.
                            stmt.setLong(8, agg.windowEndMillis)
                        },
                ),
            ).name("sink $table")
            .uid("sink-$label")
    }

    /**
     * Накопитель агрегата.
     *
     * Уникальные заказы считаются через множество идентификаторов: заказ
     * с пятью позициями в одной категории — это один заказ, а не пять.
     * Множество ограничено размером окна, поэтому состояние остаётся
     * небольшим; для суток такой подход уже не подошёл бы.
     */
    private class Accumulator {
        val orderIds: MutableSet<String> = HashSet()
        var revenueMinor: Long = 0
        var marginMinor: Long = 0
    }

    private class SalesAggregator : AggregateFunction<Contribution, Accumulator, Triple<Long, Long, Long>> {
        override fun createAccumulator() = Accumulator()

        override fun add(
            value: Contribution,
            accumulator: Accumulator,
        ): Accumulator {
            accumulator.orderIds.add(value.orderId)
            accumulator.revenueMinor += value.revenueMinor
            accumulator.marginMinor += value.marginMinor
            return accumulator
        }

        override fun getResult(accumulator: Accumulator): Triple<Long, Long, Long> =
            Triple(
                accumulator.orderIds.size.toLong(),
                accumulator.revenueMinor,
                accumulator.marginMinor,
            )

        override fun merge(
            a: Accumulator,
            b: Accumulator,
        ): Accumulator {
            a.orderIds.addAll(b.orderIds)
            a.revenueMinor += b.revenueMinor
            a.marginMinor += b.marginMinor
            return a
        }
    }

    /** Добавляет к результату границы окна и ключ. */
    private class WindowLabeler :
        org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction<
            Triple<Long, Long, Long>,
            Aggregate,
            Key,
            TimeWindow,
        >() {
        override fun process(
            key: Key,
            context: Context,
            elements: Iterable<Triple<Long, Long, Long>>,
            out: Collector<Aggregate>,
        ) {
            val (orders, revenue, margin) = elements.first()
            out.collect(
                Aggregate(
                    windowStartMillis = context.window().start,
                    windowEndMillis = context.window().end,
                    category = key.category,
                    region = key.region,
                    ordersCount = orders,
                    revenueMinor = revenue,
                    marginMinor = margin,
                ),
            )
        }
    }
}
