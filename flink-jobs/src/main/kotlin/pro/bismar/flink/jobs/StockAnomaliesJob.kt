package pro.bismar.flink.jobs

import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.serialization.SerializationSchema
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.util.Collector
import pro.bismar.flink.Config
import pro.bismar.flink.serde.AlertJson
import pro.bismar.flink.serde.AvroSchemas
import pro.bismar.flink.sink.ClickHouseSink
import java.sql.Timestamp
import java.time.Duration
import java.util.UUID

private val LOG = KotlinLogging.logger {}

/**
 * Поиск аномалий остатков. Результат → топик alerts.stock и ClickHouse.
 *
 * Три вида аномалий, и каждая требует разного:
 *
 *  1. **Отрицательный остаток** — проверка одного значения, состояние
 *     не нужно. Это всегда ошибка учёта: зарезервировано больше, чем есть.
 *  2. **Резкое падение** — нужно ПРЕДЫДУЩЕЕ значение по той же позиции,
 *     то есть keyed state. Падение считается относительным: минус 100 штук
 *     при остатке 10 000 — норма, при остатке 150 — повод для алерта.
 *  3. **«Закончится через N дней»** — нужна скорость продаж, то есть
 *     накопленная за окно история изменений. Считается по убыли остатка,
 *     а не по заказам: так учитываются и отгрузки, и списания, и корректировки.
 *
 * Источник — CDC-топик остатков (Avro + Schema Registry), а не бизнес-события:
 * остаток меняется не только заказами, и алерт должен срабатывать на любое
 * изменение, включая ручную корректировку кладовщика.
 */
object StockAnomaliesJob {
    private const val JOB_NAME = "stock-anomalies"

    /** Относительное падение, начиная с которого поднимается алерт. */
    private const val SHARP_DROP_RATIO = 0.4

    /** Абсолютный минимум падения: шум на мелких остатках не интересен. */
    private const val SHARP_DROP_MIN_UNITS = 20L

    /** Горизонт прогноза исчерпания. */
    private const val RUNOUT_WARNING_DAYS = 14.0

    /** Сколько последних изменений хранить для оценки скорости. */
    private const val VELOCITY_WINDOW_SIZE = 20

    data class StockAlert(
        val eventId: String,
        val occurredAtMillis: Long,
        val kind: String,
        val severity: String,
        val sku: String,
        val warehouseId: String,
        val quantity: Long,
        val delta: Long,
        val daysToRunout: Double,
        val salesVelocityPerDay: Double,
        val message: String,
    )

    /** Снимок остатка из CDC. */
    data class StockSnapshot(
        val warehouseId: String,
        val sku: String,
        val quantity: Long,
        val reserved: Long,
        val updatedAtMillis: Long,
    ) {
        val available: Long get() = quantity - reserved
    }

    /** Состояние по позиции: предыдущий остаток и история убыли. */
    data class PositionState(
        var lastAvailable: Long = Long.MIN_VALUE,
        var lastSeenMillis: Long = 0,
        // Кольцевой буфер убыли: (миллисекунды, сколько ушло).
        var decrements: MutableList<Pair<Long, Long>> = mutableListOf(),
    )

    fun run() {
        val env = Config.environment(JOB_NAME)

        // CDC приезжает в Avro со схемой в реестре — это штатный путь
        // Debezium, см. ADR-0011.
        val source =
            KafkaSource
                .builder<org.apache.avro.generic.GenericRecord>()
                .setBootstrapServers(Config.kafkaBootstrap)
                .setTopics(Config.TOPIC_CDC_STOCK)
                .setGroupId("flink-$JOB_NAME")
                .setStartingOffsets(
                    OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.LATEST,
                    ),
                ).setValueOnlyDeserializer(
                    ConfluentRegistryAvroDeserializationSchema.forGeneric(
                        // Схему читаем из реестра по сообщению; передаём
                        // пустую схему-заглушку, которую библиотека заменит
                        // на фактическую из реестра.
                        AvroSchemas.stockCdc(),
                        Config.schemaRegistryUrl,
                    ),
                ).build()

        val snapshots: DataStream<StockSnapshot> =
            env
                .fromSource(
                    source,
                    WatermarkStrategy
                        .forBoundedOutOfOrderness<org.apache.avro.generic.GenericRecord>(
                            Duration.ofSeconds(10),
                        ).withIdleness(Duration.ofMinutes(1)),
                    "cdc-stock",
                ).name("source: ${Config.TOPIC_CDC_STOCK}")
                .uid("source-cdc-stock")
                .map { record ->
                    StockSnapshot(
                        warehouseId = record.get("warehouse_id").toString(),
                        sku = record.get("sku").toString(),
                        quantity = (record.get("quantity") as Number).toLong(),
                        reserved = (record.get("reserved") as Number).toLong(),
                        updatedAtMillis =
                            (record.get("__ts_ms") as? Number)?.toLong()
                                ?: System.currentTimeMillis(),
                    )
                }.name("parse cdc stock")
                .uid("parse-cdc-stock")
                .returns(StockSnapshot::class.java)

        val alerts: DataStream<StockAlert> =
            snapshots
                .keyBy { "${it.warehouseId}|${it.sku}" }
                .process(AnomalyDetector())
                .name("detect anomalies")
                .uid("detect-anomalies")

        // Алерт идёт двумя путями: в Kafka — для подписчиков (включая
        // ai-directors-svc), в ClickHouse — для табло и истории.
        writeToClickHouse(alerts)
        writeToKafka(alerts)

        LOG.info { "запускаю джобу $JOB_NAME" }
        env.execute(JOB_NAME)
    }

    private fun writeToClickHouse(alerts: DataStream<StockAlert>) {
        val insertSql =
            """
            INSERT INTO raw.stock_alerts
                (event_id, occurred_at, kind, severity, sku, warehouse_id,
                 quantity, delta, days_to_runout, sales_velocity_per_day,
                 message, trace_id, version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent()

        alerts
            .sinkTo(
                ClickHouseSink(
                    jdbcUrl = Config.clickhouseUrl,
                    user = Config.clickhouseUser,
                    password = Config.clickhousePassword,
                    insertSql = insertSql,
                    batchSize = 50,
                    binder =
                        ClickHouseSink.StatementBinder { stmt, a ->
                            stmt.setString(1, a.eventId)
                            stmt.setTimestamp(2, Timestamp(a.occurredAtMillis))
                            stmt.setString(3, a.kind)
                            stmt.setString(4, a.severity)
                            stmt.setString(5, a.sku)
                            stmt.setString(6, a.warehouseId)
                            stmt.setLong(7, a.quantity)
                            stmt.setLong(8, a.delta)
                            stmt.setDouble(9, a.daysToRunout)
                            stmt.setDouble(10, a.salesVelocityPerDay)
                            stmt.setString(11, a.message)
                            stmt.setString(12, "")
                            stmt.setLong(13, a.occurredAtMillis)
                        },
                ),
            ).name("sink raw.stock_alerts")
            .uid("sink-stock-alerts-ch")
    }

    private fun writeToKafka(alerts: DataStream<StockAlert>) {
        // Алерты публикуются в JSON, а не в Protobuf.
        //
        // Причина: подписчики алертов — это дашборды и агент; им нужна
        // читаемость и возможность добавить поле без регистрации новой
        // версии схемы. Контракт на бизнес-события (Protobuf + реестр)
        // остаётся строгим именно потому, что там контракт между командами,
        // а здесь — поток наблюдений, производный от него.
        val sink =
            org.apache.flink.connector.kafka.sink.KafkaSink
                .builder<StockAlert>()
                .setBootstrapServers(Config.kafkaBootstrap)
                .setRecordSerializer(
                    org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema
                        .builder<StockAlert>()
                        .setTopic(Config.TOPIC_STOCK_ALERTS)
                        // Явные объекты вместо лямбд: у setKey/ValueSerializationSchema
                        // дженерик вида <T extends IN>, и Kotlin не выводит T
                        // из лямбды — компилятор падает на «Cannot infer type».
                        .setKeySerializationSchema(
                            object : SerializationSchema<StockAlert> {
                                override fun serialize(a: StockAlert): ByteArray = "${'$'}{a.warehouseId}|${'$'}{a.sku}".toByteArray()
                            },
                        ).setValueSerializationSchema(
                            object : SerializationSchema<StockAlert> {
                                override fun serialize(a: StockAlert): ByteArray = AlertJson.encode(a).toByteArray()
                            },
                        ).build(),
                )
                // Транзакционный sink: вместе с чекпоинтами даёт exactly-once
                // в Kafka. Без этого перезапуск TaskManager дублировал бы алерты,
                // и smoke-stream это бы поймал.
                .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("bismar-stock-anomalies")
                .build()

        alerts
            .sinkTo(sink)
            .name("sink ${Config.TOPIC_STOCK_ALERTS}")
            .uid("sink-stock-alerts-kafka")
    }

    /**
     * Детектор аномалий по одной позиции склада.
     *
     * Состояние — предыдущий остаток и история убыли. Хранится в keyed state,
     * то есть попадает в чекпоинт: после перезапуска джоба не поднимает
     * повторно алерты по уже обработанным изменениям и не теряет базу
     * для расчёта скорости.
     */
    private class AnomalyDetector : KeyedProcessFunction<String, StockSnapshot, StockAlert>() {
        private lateinit var state: ValueState<PositionState>

        // В Flink 2.x RichFunction.open принимает OpenContext,
        // а не Configuration: старая подпись удалена.
        override fun open(openContext: OpenContext) {
            val descriptor: ValueStateDescriptor<PositionState> =
                ValueStateDescriptor(
                    "position-state",
                    TypeInformation.of(PositionState::class.java),
                )
            state = runtimeContext.getState(descriptor)
        }

        override fun processElement(
            snapshot: StockSnapshot,
            ctx: Context,
            out: Collector<StockAlert>,
        ) {
            val current = state.value() ?: PositionState()

            // ---- 1. Отрицательный остаток.
            if (snapshot.available < 0) {
                out.collect(
                    alert(
                        snapshot = snapshot,
                        kind = "STOCK_ALERT_KIND_NEGATIVE",
                        severity = "ALERT_SEVERITY_CRITICAL",
                        delta = 0,
                        daysToRunout = 0.0,
                        velocity = 0.0,
                        message =
                            "отрицательный доступный остаток: " +
                                "${snapshot.quantity} на складе, ${snapshot.reserved} в резерве",
                    ),
                )
            }

            // ---- 2. Резкое падение.
            if (current.lastAvailable != Long.MIN_VALUE) {
                val delta = snapshot.available - current.lastAvailable
                if (delta < 0) {
                    val drop = -delta
                    val ratio =
                        if (current.lastAvailable > 0) {
                            drop.toDouble() / current.lastAvailable
                        } else {
                            0.0
                        }
                    if (drop >= SHARP_DROP_MIN_UNITS && ratio >= SHARP_DROP_RATIO) {
                        out.collect(
                            alert(
                                snapshot = snapshot,
                                kind = "STOCK_ALERT_KIND_SHARP_DROP",
                                severity =
                                    if (ratio >= 0.8) {
                                        "ALERT_SEVERITY_CRITICAL"
                                    } else {
                                        "ALERT_SEVERITY_WARNING"
                                    },
                                delta = delta,
                                daysToRunout = 0.0,
                                velocity = 0.0,
                                message =
                                    "остаток упал на $drop " +
                                        "(${"%.0f".format(ratio * 100)} %) " +
                                        "с ${current.lastAvailable} до ${snapshot.available}",
                            ),
                        )
                    }

                    // Убыль идёт в историю скорости только если она
                    // отрицательная: приход товара не ускоряет продажи.
                    current.decrements.add(snapshot.updatedAtMillis to drop)
                    if (current.decrements.size > VELOCITY_WINDOW_SIZE) {
                        current.decrements =
                            current.decrements
                                .takeLast(VELOCITY_WINDOW_SIZE)
                                .toMutableList()
                    }
                }
            }

            // ---- 3. Прогноз исчерпания.
            val velocity = velocityPerDay(current.decrements)
            if (velocity > 0 && snapshot.available >= 0) {
                val days = snapshot.available / velocity
                if (days <= RUNOUT_WARNING_DAYS) {
                    out.collect(
                        alert(
                            snapshot = snapshot,
                            kind = "STOCK_ALERT_KIND_RUNOUT_FORECAST",
                            severity =
                                if (days <= 3) {
                                    "ALERT_SEVERITY_CRITICAL"
                                } else {
                                    "ALERT_SEVERITY_WARNING"
                                },
                            delta = 0,
                            daysToRunout = days,
                            velocity = velocity,
                            message =
                                "закончится через ${"%.1f".format(days)} дн. " +
                                    "при текущей скорости ${"%.1f".format(velocity)} шт/день",
                        ),
                    )
                }
            }

            current.lastAvailable = snapshot.available
            current.lastSeenMillis = snapshot.updatedAtMillis
            state.update(current)
        }

        /**
         * Скорость расхода в штуках за сутки по накопленной убыли.
         *
         * Делится на фактический интервал между первым и последним
         * наблюдением, а не на фиксированное окно: если изменений было
         * мало и они растянуты на месяц, скорость должна выйти низкой,
         * а не завышенной делением на пару дней.
         */
        private fun velocityPerDay(decrements: List<Pair<Long, Long>>): Double {
            if (decrements.size < 2) return 0.0
            val first = decrements.first().first
            val last = decrements.last().first
            val spanMillis = last - first
            if (spanMillis <= 0) return 0.0
            val totalUnits = decrements.sumOf { it.second }
            val spanDays = spanMillis.toDouble() / Duration.ofDays(1).toMillis()
            return if (spanDays > 0) totalUnits / spanDays else 0.0
        }

        private fun alert(
            snapshot: StockSnapshot,
            kind: String,
            severity: String,
            delta: Long,
            daysToRunout: Double,
            velocity: Double,
            message: String,
        ): StockAlert {
            // event_id детерминирован: вид аномалии + позиция + момент
            // наблюдения. При повторной обработке после восстановления
            // получается тот же id, и ReplacingMergeTree схлопывает дубль.
            val seed = "$kind|${snapshot.warehouseId}|${snapshot.sku}|${snapshot.updatedAtMillis}"
            return StockAlert(
                eventId = UUID.nameUUIDFromBytes(seed.toByteArray()).toString(),
                occurredAtMillis = snapshot.updatedAtMillis,
                kind = kind,
                severity = severity,
                sku = snapshot.sku,
                warehouseId = snapshot.warehouseId,
                quantity = snapshot.available,
                delta = delta,
                daysToRunout = daysToRunout,
                salesVelocityPerDay = velocity,
                message = message,
            )
        }
    }
}
