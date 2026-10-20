package pro.bismar.flink.jobs

import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.OpenContext
import org.apache.flink.api.common.functions.RichMapFunction
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.table.data.GenericRowData
import org.apache.flink.table.data.RowData
import org.apache.flink.table.data.StringData
import org.apache.flink.table.data.TimestampData
import org.apache.flink.util.Collector
import org.apache.kafka.clients.consumer.ConsumerRecord
import pro.bismar.flink.Config
import java.time.Instant
import java.util.regex.Pattern

private val LOG = KotlinLogging.logger {}

/**
 * Все топики `cdc.*` → bronze-слой Iceberg.
 *
 * ТРЕБОВАНИЕ: новый CDC-топик должен появляться в Iceberg БЕЗ изменения
 * и перезапуска джобы. Здесь это выполняется буквально, и достигается
 * двумя решениями.
 *
 * **1. Подписка по шаблону.** Источник подписан на `cdc\.public\..*`, а не
 * на список топиков. Kafka-коннектор Flink переопрашивает список каждые
 * 30 секунд (`partition.discovery.interval.ms`) и подхватывает новый топик
 * сам, без рестарта.
 *
 * **2. Одна bronze-таблица, а не таблица на топик.** Это ключевое решение,
 * и оно требует объяснения.
 *
 * Естественное желание — писать каждый топик в свою таблицу `bronze.<table>`.
 * Для этого нужен Dynamic Iceberg Sink, который выбирает таблицу во время
 * выполнения и создаёт её на лету. Он существует, но его наличие и API
 * зависят от версии Iceberg-runtime, а версия у нас зафиксирована парой
 * «Flink 2.2 ↔ Iceberg 1.12» и менять её нельзя (ADR-0013).
 *
 * Поэтому bronze сделан **одной append-only таблицей** `bronze.cdc_events`
 * с колонкой `source_topic` в ключе партиционирования. Новый топик — это
 * новое значение в существующей колонке, то есть никаких изменений схемы
 * и никакого создания таблицы вообще. Требование выполняется не «обходным
 * путём», а потому что при такой модели менять нечего.
 *
 * Типизированные таблицы появляются на следующем слое: модели `silver.*`
 * в dbt (target trino) проецируют `bronze.cdc_events` в типизированные
 * таблицы по `source_topic`. То есть схема применяется при чтении —
 * ровно так, как и принято в lakehouse: bronze хранит факт доставки,
 * silver придаёт ему форму.
 *
 * Цена решения: запрос к одной таблице по `source_topic` вместо запроса
 * к отдельной таблице. Она закрыта партиционированием по
 * `(source_topic, day(ingested_at))` — Trino и Spark отсекают партиции
 * по первому же условию.
 *
 * Payload кладётся как JSON-строка: Avro-схема CDC уже лежит в Schema
 * Registry, и дублировать её в схеме Iceberg-таблицы означало бы завести
 * второй источник истины, который придётся синхронизировать при каждом
 * `ALTER TABLE` в Postgres.
 */
object CdcToIcebergJob {
    private const val JOB_NAME = "cdc-to-iceberg"
    private const val TOPIC_DISCOVERY_INTERVAL_MS = 30_000L

    const val BRONZE_TABLE = "cdc_events"

    /** Одна строка bronze-слоя. */
    data class CdcEvent(
        val sourceTopic: String,
        val sourcePartition: Int,
        val sourceOffset: Long,
        val recordKey: String,
        val payloadJson: String,
        val op: String,
        val tsMillis: Long,
        val ingestedAtMillis: Long,
    )

    fun run() {
        val env = Config.environment(JOB_NAME)

        val source =
            KafkaSource
                .builder<CdcEvent>()
                .setBootstrapServers(Config.kafkaBootstrap)
                // Шаблон, а не перечисление: это и есть «новый топик без рестарта».
                .setTopicPattern(Pattern.compile(Config.CDC_TOPIC_PATTERN))
                .setGroupId("flink-$JOB_NAME")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty(
                    "partition.discovery.interval.ms",
                    TOPIC_DISCOVERY_INTERVAL_MS.toString(),
                )
                // Десериализатор работает с ЦЕЛОЙ записью, а не только со
                // значением: имя топика, партиция и offset нужны в bronze,
                // и взять их можно только здесь.
                .setDeserializer(CdcRecordDeserializer(Config.schemaRegistryUrl))
                .build()

        val events: DataStream<CdcEvent> =
            env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "cdc-all")
                .name("source: ${Config.CDC_TOPIC_PATTERN}")
                .uid("source-cdc-all")

        val rows: DataStream<RowData> =
            events
                .map(ToRowData())
                .name("to RowData")
                .uid("cdc-to-rowdata")
                .returns(
                    org.apache.flink.api.common.typeinfo.TypeInformation
                        .of(RowData::class.java),
                )

        IcebergBronzeSink.attach(rows)

        LOG.info {
            "запускаю джобу $JOB_NAME: шаблон топиков ${Config.CDC_TOPIC_PATTERN}, " +
                "переопрос каждые ${TOPIC_DISCOVERY_INTERVAL_MS / 1000} с"
        }
        env.execute(JOB_NAME)
    }

    /**
     * Разбирает CDC-запись: Avro по схеме из реестра → JSON-строка.
     *
     * Схема читателя НЕ задаётся: `KafkaAvroDeserializer` в режиме
     * GenericRecord берёт схему писателя из реестра по id в сообщении.
     * Поэтому `ALTER TABLE` в Postgres доезжает до bronze сам, без
     * изменений в джобе.
     */
    private class CdcRecordDeserializer(
        private val schemaRegistryUrl: String,
    ) : KafkaRecordDeserializationSchema<CdcEvent> {
        @Transient
        private var deserializer: KafkaAvroDeserializer? = null

        @Transient
        private var failures: org.apache.flink.metrics.Counter? = null

        // Подпись задана KafkaRecordDeserializationSchema: контекст тот же,
        // что у DeserializationSchema, а не UserCodeClassLoader.
        override fun open(context: org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext) {
            val client =
                CachedSchemaRegistryClient(
                    listOf(schemaRegistryUrl),
                    1000,
                    listOf(AvroSchemaProvider()),
                    emptyMap<String, Any>(),
                )
            failures =
                context.metricGroup
                    .addGroup("bismar")
                    .counter("cdc_deserialization_failures")

            deserializer =
                KafkaAvroDeserializer(client).apply {
                    val props: Map<String, Any> =
                        mapOf(
                            KafkaAvroDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG to schemaRegistryUrl,
                            // GenericRecord: схема берётся из реестра,
                            // конкретный класс не нужен.
                            KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG to false,
                        )
                    configure(props, false)
                }
        }

        override fun deserialize(
            record: ConsumerRecord<ByteArray, ByteArray>,
            out: Collector<CdcEvent>,
        ) {
            val value = record.value()
            if (value == null || value.isEmpty()) {
                // Tombstone: в CDC-режиме rewrite его быть не должно,
                // но если он пришёл — это не причина падать.
                return
            }

            val decoded =
                try {
                    deserializer?.deserialize(record.topic(), value) as? GenericRecord
                } catch (e: Exception) {
                    failures?.inc()
                    LOG.warn(e) {
                        "не удалось разобрать CDC-запись topic=${record.topic()} " +
                            "partition=${record.partition()} offset=${record.offset()}; пропущена"
                    }
                    null
                } ?: return

            // GenericRecord.toString() даёт JSON по схеме писателя.
            // Это и есть «схема при чтении»: silver-модели парсят JSON,
            // а bronze хранит факт доставки как есть.
            val payloadJson = decoded.toString()

            out.collect(
                CdcEvent(
                    sourceTopic = record.topic(),
                    sourcePartition = record.partition(),
                    sourceOffset = record.offset(),
                    recordKey = record.key()?.let { String(it) } ?: "",
                    payloadJson = payloadJson,
                    op = decoded.readString("__op"),
                    tsMillis = decoded.readLong("__ts_ms") ?: record.timestamp(),
                    ingestedAtMillis = System.currentTimeMillis(),
                ),
            )
        }

        override fun getProducedType(): org.apache.flink.api.common.typeinfo.TypeInformation<CdcEvent> =
            org.apache.flink.api.common.typeinfo.TypeInformation
                .of(CdcEvent::class.java)

        private fun GenericRecord.readString(field: String): String = runCatching { get(field)?.toString() ?: "" }.getOrDefault("")

        private fun GenericRecord.readLong(field: String): Long? = runCatching { (get(field) as? Number)?.toLong() }.getOrNull()
    }

    /** Преобразование в RowData под схему bronze-таблицы. */
    private class ToRowData : RichMapFunction<CdcEvent, RowData>() {
        private var rowsConverted: org.apache.flink.metrics.Counter? = null

        override fun open(openContext: OpenContext) {
            rowsConverted =
                runtimeContext.metricGroup
                    .addGroup("bismar")
                    .counter("bronze_rows_converted")
        }

        override fun map(e: CdcEvent): RowData {
            rowsConverted?.inc()
            // Порядок колонок должен совпадать с IcebergBronzeSink.SCHEMA.
            return GenericRowData.of(
                StringData.fromString(e.sourceTopic),
                e.sourcePartition,
                e.sourceOffset,
                StringData.fromString(e.recordKey),
                StringData.fromString(e.payloadJson),
                StringData.fromString(e.op),
                TimestampData.fromInstant(Instant.ofEpochMilli(e.tsMillis)),
                TimestampData.fromInstant(Instant.ofEpochMilli(e.ingestedAtMillis)),
            )
        }
    }
}
