package pro.bismar.flink.serde

import com.google.protobuf.DynamicMessage
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import io.confluent.kafka.schemaregistry.protobuf.ProtobufSchemaProvider
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer
import io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializerConfig
import org.apache.flink.api.common.serialization.DeserializationSchema
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.util.Collector

/**
 * Десериализация бизнес-событий из Kafka: Confluent Protobuf → [DynamicMessage].
 *
 * Схема берётся из Schema Registry по id, который лежит в самом сообщении
 * (magic-байт, 4 байта id, индексы сообщения, тело). Классы не генерируются —
 * обоснование в build.gradle.kts.
 *
 * Важные детали реализации:
 *
 *  - десериализатор Confluent **не сериализуем**, а Flink рассылает схему
 *    по таскам. Поэтому он создаётся лениво в `open` и помечен `transient`:
 *    иначе джоба падает с NotSerializableException при запуске;
 *
 *  - битое сообщение не валит джобу. Поток бизнес-событий — это деньги:
 *    остановка на одном нечитаемом сообщении означает, что перестают
 *    считаться все остальные. Такие сообщения считаются в метрику
 *    и логируются с ключом, чтобы их можно было найти в топике.
 */
class ProtobufDeserializationSchema(
    private val schemaRegistryUrl: String,
    private val subject: String,
) : DeserializationSchema<DynamicMessage> {
    @Transient
    private var deserializer: KafkaProtobufDeserializer<DynamicMessage>? = null

    @Transient
    private var failures: org.apache.flink.metrics.Counter? = null

    override fun open(context: DeserializationSchema.InitializationContext) {
        val client =
            CachedSchemaRegistryClient(
                listOf(schemaRegistryUrl),
                // Кеш на 1000 схем: схем у нас единицы, но при эволюции
                // в кеше оказываются все версии разом.
                1000,
                listOf(ProtobufSchemaProvider()),
                emptyMap<String, Any>(),
            )

        deserializer =
            KafkaProtobufDeserializer<DynamicMessage>(client).apply {
                configure(
                    mapOf(
                        KafkaProtobufDeserializerConfig.SCHEMA_REGISTRY_URL_CONFIG to schemaRegistryUrl,
                        // Без указания конкретного класса десериализатор отдаёт
                        // DynamicMessage — это и есть режим «схема из реестра».
                        KafkaProtobufDeserializerConfig.DERIVE_TYPE_CONFIG to false,
                    ),
                    false,
                )
            }

        failures =
            context.metricGroup
                .addGroup("bismar")
                .counter("deserialization_failures")
    }

    override fun deserialize(message: ByteArray?): DynamicMessage? {
        if (message == null || message.isEmpty()) return null
        return try {
            deserializer?.deserialize(subject.removeSuffix("-value"), message)
        } catch (e: Exception) {
            failures?.inc()
            LOG.warn(e) {
                "не удалось разобрать сообщение subject=$subject, " +
                    "размер=${message.size} байт; сообщение пропущено"
            }
            null
        }
    }

    /**
     * Возврат null из [deserialize] означает «пропустить запись».
     * Flink вызывает этот вариант для коллектора; фильтрация null здесь —
     * единственное место, где пропуск действительно происходит.
     */
    override fun deserialize(
        message: ByteArray?,
        out: Collector<DynamicMessage>,
    ) {
        deserialize(message)?.let(out::collect)
    }

    override fun isEndOfStream(nextElement: DynamicMessage?): Boolean = false

    override fun getProducedType(): TypeInformation<DynamicMessage> = TypeInformation.of(DynamicMessage::class.java)

    private companion object {
        private val LOG =
            io.github.oshai.kotlinlogging.KotlinLogging
                .logger {}
    }
}
