package pro.bismar.flink.jobs

import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.table.data.RowData
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.flink.CatalogLoader
import org.apache.iceberg.flink.TableLoader
import org.apache.iceberg.flink.sink.IcebergSink
import org.apache.iceberg.rest.RESTCatalog
import org.apache.iceberg.types.Types

private val LOG = KotlinLogging.logger {}

/**
 * Запись bronze-слоя в Iceberg.
 *
 * Схема таблицы фиксирована и узка намеренно: содержимое CDC-записи лежит
 * в `payload_json`, а её структура описана Avro-схемой в Schema Registry.
 * Дублировать эту структуру в схеме Iceberg означало бы завести второй
 * источник истины, который придётся синхронизировать при каждом
 * `ALTER TABLE` в Postgres — см. комментарий в [CdcToIcebergJob].
 *
 * Партиционирование `(source_topic, day(ingested_at))`: первый уровень
 * отсекает топик (то есть таблицу-источник) за одно сравнение, второй —
 * диапазон дат. Именно так к bronze обращаются silver-модели dbt.
 */
object IcebergBronzeSink {
    private const val DATABASE = "bronze"

    /**
     * Схема bronze. Порядок полей должен совпадать с порядком в
     * `CdcToIcebergJob.ToRowData.map` — RowData позиционный, и
     * перестановка колонок здесь молча испортит данные.
     */
    val SCHEMA: Schema =
        Schema(
            Types.NestedField.required(1, "source_topic", Types.StringType.get()),
            Types.NestedField.required(2, "source_partition", Types.IntegerType.get()),
            Types.NestedField.required(3, "source_offset", Types.LongType.get()),
            Types.NestedField.optional(4, "record_key", Types.StringType.get()),
            Types.NestedField.required(5, "payload_json", Types.StringType.get()),
            Types.NestedField.optional(6, "op", Types.StringType.get()),
            Types.NestedField.required(7, "ts", Types.TimestampType.withZone()),
            Types.NestedField.required(8, "ingested_at", Types.TimestampType.withZone()),
        )

    private val PARTITION_SPEC: PartitionSpec =
        PartitionSpec
            .builderFor(SCHEMA)
            .identity("source_topic")
            .day("ingested_at")
            .build()

    /** Подключает sink к потоку и создаёт таблицу, если её ещё нет. */
    fun attach(rows: DataStream<RowData>) {
        val catalogProps =
            mapOf(
                "type" to "rest",
                "uri" to (System.getenv("ICEBERG_CATALOG_URL") ?: "http://lakekeeper:8181/catalog"),
                "warehouse" to (System.getenv("ICEBERG_WAREHOUSE") ?: "bismar"),
                "io-impl" to "org.apache.iceberg.aws.s3.S3FileIO",
                "s3.endpoint" to (System.getenv("S3_ENDPOINT") ?: "http://seaweedfs:8333"),
                // SeaweedFS не поддерживает virtual-hosted-style адресацию
                // бакетов: без path-style клиент обратится к
                // bismar-lake.seaweedfs:8333 и не найдёт хост.
                "s3.path-style-access" to "true",
                "s3.access-key-id" to (System.getenv("S3_ACCESS_KEY") ?: ""),
                "s3.secret-access-key" to (System.getenv("S3_SECRET_KEY") ?: ""),
            )

        ensureTable(catalogProps)

        val catalogLoader =
            CatalogLoader.rest(
                "bismar",
                org.apache.hadoop.conf
                    .Configuration(),
                catalogProps,
            )
        val tableLoader =
            TableLoader.fromCatalog(
                catalogLoader,
                TableIdentifier.of(DATABASE, CdcToIcebergJob.BRONZE_TABLE),
            )

        IcebergSink
            .forRowData(rows)
            .tableLoader(tableLoader)
            // Апсертов нет: bronze — это журнал доставки, в нём не бывает
            // обновлений строки. Любое изменение в источнике приезжает
            // новой строкой с новым offset.
            .upsert(false)
            // Коммит Iceberg привязан к чекпоинту Flink: снапшот появляется
            // ровно тогда, когда чекпоинт успешен. Это и даёт согласованность
            // между смещениями Kafka и содержимым таблицы.
            .writeParallelism(rows.parallelism)
            .append()

        LOG.info {
            "sink Iceberg подключён: $DATABASE.${CdcToIcebergJob.BRONZE_TABLE}, " +
                "партиционирование по (source_topic, day(ingested_at))"
        }
    }

    /**
     * Создаёт namespace и таблицу, если их нет.
     *
     * Делается джобой, а не миграцией: таблица принадлежит потоковому
     * слою, и её схема задана здесь же, рядом с кодом, который в неё пишет.
     * Отдельная миграция означала бы, что схему можно поменять, не
     * тронув джобу.
     */
    private fun ensureTable(catalogProps: Map<String, String>) {
        RESTCatalog().use { catalog ->
            catalog.setConf(
                org.apache.hadoop.conf
                    .Configuration(),
            )
            catalog.initialize("bismar", catalogProps)

            val namespace = Namespace.of(DATABASE)
            if (!catalog.namespaceExists(namespace)) {
                LOG.info { "создаю namespace $DATABASE" }
                catalog.createNamespace(namespace)
            }

            val identifier = TableIdentifier.of(DATABASE, CdcToIcebergJob.BRONZE_TABLE)
            if (!catalog.tableExists(identifier)) {
                LOG.info { "создаю таблицу $identifier" }
                catalog.createTable(
                    identifier,
                    SCHEMA,
                    PARTITION_SPEC,
                    mapOf(
                        "write.format.default" to "parquet",
                        "write.parquet.compression-codec" to "zstd",
                        // Целевой размер файла: мелкие файлы — главная
                        // проблема потоковой записи в Iceberg. Spark-джоба
                        // обслуживания (rewrite_data_files) дополнительно
                        // склеивает их по расписанию Dagster.
                        "write.target-file-size-bytes" to "134217728",
                        // Снапшоты старше 7 дней удаляет expire_snapshots
                        // в той же джобе обслуживания.
                        "history.expire.max-snapshot-age-ms" to "604800000",
                    ),
                )
            } else {
                LOG.info { "таблица $identifier уже существует" }
            }
        }
    }
}
