package pro.bismar.flink

import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import java.time.Duration

/**
 * Конфигурация джоб из переменных окружения.
 *
 * Параметры приходят не через аргументы командной строки, а через окружение:
 * джоба перезапускается из савепойнта тем же `flink run`, и набор аргументов
 * при этом легко разъехаться с тем, с которым она запускалась изначально.
 * Окружение задаётся один раз в compose и в манифесте Flink-оператора.
 */
object Config {
    val kafkaBootstrap: String = env("KAFKA_BOOTSTRAP", "kafka:9092")
    val schemaRegistryUrl: String = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

    val clickhouseUrl: String =
        env(
            "CLICKHOUSE_JDBC_URL",
            "jdbc:ch://clickhouse:8123/default",
        )
    val clickhouseUser: String = env("CLICKHOUSE_USER", "bismar")
    val clickhousePassword: String = required("CLICKHOUSE_PASSWORD")

    val checkpointDir: String =
        env(
            "FLINK_CHECKPOINT_DIR",
            "s3a://bismar-flink-checkpoints/checkpoints",
        )
    val parallelism: Int = env("FLINK_PARALLELISM", "2").toInt()

    /**
     * Интервал чекпоинтов. 30 с — компромисс: при падении теряется не больше
     * 30 с прогресса, но и накладные расходы на запись состояния в S3
     * на ноутбуке остаются терпимыми.
     */
    val checkpointInterval: Duration =
        Duration.ofSeconds(
            env("FLINK_CHECKPOINT_INTERVAL_SECONDS", "30").toLong(),
        )

    // Топики.
    const val TOPIC_ORDER_EVENTS = "bismar.orders.events"
    const val TOPIC_STOCK_EVENTS = "bismar.stock.events"
    const val TOPIC_ORDERS_ENRICHED = "orders.enriched"
    const val TOPIC_STOCK_ALERTS = "alerts.stock"
    const val TOPIC_CDC_PRODUCTS = "cdc.public.products"
    const val TOPIC_CDC_CUSTOMERS = "cdc.public.customers"
    const val TOPIC_CDC_STOCK = "cdc.public.stock"

    /**
     * Шаблон CDC-топиков: по нему джоба cdc-to-iceberg подписывается
     * регулярным выражением, и новый топик подхватывается без изменения джобы.
     */
    const val CDC_TOPIC_PATTERN = "cdc\\.public\\..*"

    private fun env(
        key: String,
        default: String,
    ): String = System.getenv(key)?.takeIf { it.isNotBlank() } ?: default

    private fun required(key: String): String =
        System.getenv(key)?.takeIf { it.isNotBlank() }
            ?: error(
                "Flink: не задана обязательная переменная окружения $key. " +
                    "Проверьте deploy/compose/docker-compose.yml, профиль stream.",
            )

    /**
     * Готовит окружение джобы.
     *
     * Все настройки задаются ключами [Configuration], а не сеттерами
     * `StreamExecutionEnvironment` и `CheckpointConfig`. Это осознанно:
     * в Flink 2.x значительная часть программных сеттеров удалена или
     * признана устаревшей в пользу конфигурации, и ключи остаются
     * стабильным, документированным интерфейсом. Заодно ровно эти же ключи
     * лежат в `deploy/compose/conf/flink/flink-conf.yaml` — то, что задано
     * здесь, перекрывает кластерное значение для конкретной джобы.
     *
     * Ключевые решения и почему именно так:
     *
     *  - `EXACTLY_ONCE` в чекпоинтах: без него транзакционный Kafka-sink
     *    не сможет гарантировать отсутствие дублей;
     *  - `RETAIN_ON_CANCELLATION`: чекпоинт сохраняется при остановке джобы,
     *    иначе остановка на обновление означала бы перечитывание топика
     *    с начала;
     *  - `tolerable-failed-checkpoints > 0`: одиночный сбой записи в S3
     *    не должен валить джобу, которая в остальном работает;
     *  - `fixed-delay` с бесконечным числом попыток: при недоступном
     *    ClickHouse джоба должна ждать и повторять, а не падать
     *    окончательно, оставив поток без обработки.
     */
    fun environment(jobName: String): StreamExecutionEnvironment {
        val conf = Configuration()

        conf.setString("pipeline.name", jobName)
        conf.setString("execution.runtime-mode", "STREAMING")
        conf.setString("parallelism.default", parallelism.toString())

        conf.setString("execution.checkpointing.mode", "EXACTLY_ONCE")
        conf.setString("execution.checkpointing.interval", "${checkpointInterval.toMillis()} ms")
        // Пауза между чекпоинтами: без неё при медленном S3 чекпоинты идут
        // непрерывно и вытесняют собственно обработку потока.
        conf.setString(
            "execution.checkpointing.min-pause",
            "${checkpointInterval.toMillis() / 2} ms",
        )
        conf.setString("execution.checkpointing.timeout", "5 min")
        conf.setString("execution.checkpointing.max-concurrent-checkpoints", "1")
        conf.setString("execution.checkpointing.tolerable-failed-checkpoints", "3")
        conf.setString(
            "execution.checkpointing.externalized-checkpoint-retention",
            "RETAIN_ON_CANCELLATION",
        )
        conf.setString("execution.checkpointing.dir", checkpointDir)

        conf.setString("restart-strategy.type", "fixed-delay")
        conf.setString("restart-strategy.fixed-delay.attempts", Int.MAX_VALUE.toString())
        conf.setString("restart-strategy.fixed-delay.delay", "10 s")

        return StreamExecutionEnvironment.getExecutionEnvironment(conf)
    }
}
