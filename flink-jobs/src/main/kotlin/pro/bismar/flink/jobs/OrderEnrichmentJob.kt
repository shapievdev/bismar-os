package pro.bismar.flink.jobs

import com.google.protobuf.DynamicMessage
import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SerializationSchema
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.connector.base.DeliveryGuarantee
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema
import org.apache.flink.connector.kafka.sink.KafkaSink
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema
import org.apache.flink.streaming.api.datastream.BroadcastStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.util.Collector
import pro.bismar.flink.Config
import pro.bismar.flink.serde.AvroSchemas
import pro.bismar.flink.serde.OrderCreated
import pro.bismar.flink.serde.ProtobufDeserializationSchema
import java.time.Duration

private val LOG = KotlinLogging.logger {}

/**
 * Обогащение заказа данными клиента и товара из CDC-топиков.
 *
 * ПОЧЕМУ BROADCAST STATE, А НЕ KEYED JOIN
 * Справочники клиентов и товаров небольшие (сотни и тысячи строк) и
 * меняются редко. Keyed join потребовал бы шардировать поток заказов
 * по customer_id, а потом ещё раз по sku — то есть два шафла на каждый
 * заказ. Broadcast state рассылает справочник на все таски: заказ
 * обогащается локально, без шафла вовсе.
 *
 * Цена: справочник целиком лежит в памяти каждой таски. Для тысяч строк это
 * килобайты. Если бы справочник был на миллионы строк, выбор был бы обратным.
 *
 * ПОЧЕМУ compact-ТОПИКИ
 * Топики cdc.public.products и cdc.public.customers созданы с
 * cleanup.policy=compact (scripts/kafka-topics.sh). Это важно именно здесь:
 * при перезапуске джобы broadcast state восстанавливается перечитыванием
 * топика с начала, и compact гарантирует, что в нём лежит актуальный
 * снимок справочника, а не только недавние изменения.
 */
object OrderEnrichmentJob {
    private const val JOB_NAME = "order-enrichment"

    data class CustomerInfo(
        val name: String,
        val managerId: String,
        val region: String,
    )

    data class ProductInfo(
        val name: String,
        val category: String,
    )

    /** Обновление справочника, которое приходит по broadcast-потоку. */
    sealed interface Reference {
        data class Customer(
            val id: String,
            val info: CustomerInfo?,
            val tsMillis: Long,
        ) : Reference

        data class Product(
            val sku: String,
            val info: ProductInfo?,
            val tsMillis: Long,
        ) : Reference
    }

    data class EnrichedOrder(
        val eventId: String,
        val occurredAtMillis: Long,
        val orderId: String,
        val customerId: String,
        val customerName: String,
        val managerId: String,
        val region: String,
        val totalMinor: Long,
        val categories: List<String>,
        val traceId: String,
        /** Сколько позиций не нашли товар в справочнике. */
        val unresolvedLines: Int,
    )

    private val customerStateDescriptor =
        MapStateDescriptor(
            "customers",
            TypeInformation.of(String::class.java),
            TypeInformation.of(CustomerInfo::class.java),
        )

    private val productStateDescriptor =
        MapStateDescriptor(
            "products",
            TypeInformation.of(String::class.java),
            TypeInformation.of(ProductInfo::class.java),
        )

    fun run() {
        val env = Config.environment(JOB_NAME)

        val orders: DataStream<DynamicMessage> =
            env
                .fromSource(
                    KafkaSource
                        .builder<DynamicMessage>()
                        .setBootstrapServers(Config.kafkaBootstrap)
                        .setTopics(Config.TOPIC_ORDER_EVENTS)
                        .setGroupId("flink-$JOB_NAME")
                        .setStartingOffsets(
                            OffsetsInitializer.committedOffsets(
                                org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST,
                            ),
                        ).setValueOnlyDeserializer(
                            ProtobufDeserializationSchema(
                                Config.schemaRegistryUrl,
                                "${Config.TOPIC_ORDER_EVENTS}-value",
                            ),
                        ).build(),
                    WatermarkStrategy
                        .forBoundedOutOfOrderness<DynamicMessage>(Duration.ofSeconds(30))
                        .withIdleness(Duration.ofMinutes(1)),
                    "orders-events",
                ).name("source: ${Config.TOPIC_ORDER_EVENTS}")
                .uid("source-orders-events")

        val references: BroadcastStream<Reference> =
            customersStream(env)
                .union(productsStream(env))
                .broadcast(customerStateDescriptor, productStateDescriptor)

        val enriched: DataStream<EnrichedOrder> =
            orders
                .connect(references)
                .process(Enricher())
                .name("enrich orders")
                .uid("enrich-orders")

        val sink =
            KafkaSink
                .builder<EnrichedOrder>()
                .setBootstrapServers(Config.kafkaBootstrap)
                .setRecordSerializer(
                    KafkaRecordSerializationSchema
                        .builder<EnrichedOrder>()
                        .setTopic(Config.TOPIC_ORDERS_ENRICHED)
                        // Ключ — заказ: порядок событий одного заказа сохраняется
                        // в партиции, и потребитель может дедуплицировать по нему.
                        //
                        // Явные объекты, а не лямбды: дженерик <T extends IN>
                        // у этих методов не выводится из лямбды в Kotlin.
                        .setKeySerializationSchema(
                            object : SerializationSchema<EnrichedOrder> {
                                override fun serialize(o: EnrichedOrder): ByteArray = o.orderId.toByteArray()
                            },
                        ).setValueSerializationSchema(
                            object : SerializationSchema<EnrichedOrder> {
                                override fun serialize(o: EnrichedOrder): ByteArray = EnrichedJson.encode(o).toByteArray()
                            },
                        ).build(),
                ).setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("bismar-order-enrichment")
                .build()

        enriched
            .sinkTo(sink)
            .name("sink ${Config.TOPIC_ORDERS_ENRICHED}")
            .uid("sink-orders-enriched")

        LOG.info { "запускаю джобу $JOB_NAME" }
        env.execute(JOB_NAME)
    }

    private fun customersStream(env: org.apache.flink.streaming.api.environment.StreamExecutionEnvironment): DataStream<Reference> =
        env
            .fromSource(
                KafkaSource
                    .builder<GenericRecord>()
                    .setBootstrapServers(Config.kafkaBootstrap)
                    .setTopics(Config.TOPIC_CDC_CUSTOMERS)
                    .setGroupId("flink-$JOB_NAME-customers")
                    // Справочник читается С НАЧАЛА всегда: broadcast state должен
                    // быть полным, иначе первые заказы обогатятся пустыми
                    // значениями. Топик compact, поэтому «с начала» — это
                    // актуальный снимок, а не вся история изменений.
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forGeneric(
                            AvroSchemas.customersCdc(),
                            Config.schemaRegistryUrl,
                        ),
                    ).build(),
                WatermarkStrategy.noWatermarks(),
                "cdc-customers",
            ).name("source: ${Config.TOPIC_CDC_CUSTOMERS}")
            .uid("source-cdc-customers")
            .map { record ->
                val deleted = record.get("__deleted")?.toString() == "true"
                Reference.Customer(
                    id = record.get("customer_id").toString(),
                    info =
                        if (deleted) {
                            null
                        } else {
                            CustomerInfo(
                                name = record.get("name")?.toString() ?: "",
                                managerId = record.get("manager_id")?.toString() ?: "",
                                region = record.get("region")?.toString() ?: "",
                            )
                        },
                    tsMillis = (record.get("__ts_ms") as? Number)?.toLong() ?: 0L,
                ) as Reference
            }.name("parse customers")
            .uid("parse-customers")
            .returns(TypeInformation.of(Reference::class.java))

    private fun productsStream(env: org.apache.flink.streaming.api.environment.StreamExecutionEnvironment): DataStream<Reference> =
        env
            .fromSource(
                KafkaSource
                    .builder<GenericRecord>()
                    .setBootstrapServers(Config.kafkaBootstrap)
                    .setTopics(Config.TOPIC_CDC_PRODUCTS)
                    .setGroupId("flink-$JOB_NAME-products")
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forGeneric(
                            AvroSchemas.productsCdc(),
                            Config.schemaRegistryUrl,
                        ),
                    ).build(),
                WatermarkStrategy.noWatermarks(),
                "cdc-products",
            ).name("source: ${Config.TOPIC_CDC_PRODUCTS}")
            .uid("source-cdc-products")
            .map { record ->
                val deleted = record.get("__deleted")?.toString() == "true"
                Reference.Product(
                    sku = record.get("sku").toString(),
                    info =
                        if (deleted) {
                            null
                        } else {
                            ProductInfo(
                                name = record.get("name")?.toString() ?: "",
                                category = record.get("category")?.toString() ?: "",
                            )
                        },
                    tsMillis = (record.get("__ts_ms") as? Number)?.toLong() ?: 0L,
                ) as Reference
            }.name("parse products")
            .uid("parse-products")
            .returns(TypeInformation.of(Reference::class.java))

    /**
     * Обогащение заказа из broadcast state.
     *
     * Если справочник ещё не доехал, заказ НЕ отбрасывается: он публикуется
     * с пустыми полями и счётчиком unresolved_lines. Отбрасывать было бы
     * хуже — заказ пропал бы из потока навсегда, а задержка справочника
     * при старте джобы это штатная, временная ситуация. Счётчик
     * unresolved_lines видно на дашборде, и он должен падать до нуля
     * через несколько секунд после старта.
     */
    private class Enricher : BroadcastProcessFunction<DynamicMessage, Reference, EnrichedOrder>() {
        override fun processElement(
            message: DynamicMessage,
            ctx: ReadOnlyContext,
            out: Collector<EnrichedOrder>,
        ) {
            if (!OrderCreated.isOrderCreated(message)) return
            val order = OrderCreated.from(message)

            val customers = ctx.getBroadcastState(customerStateDescriptor)
            val products = ctx.getBroadcastState(productStateDescriptor)

            val customer = customers.get(order.customerId)
            var unresolved = 0
            val categories =
                order.lines
                    .map { line ->
                        val product = products.get(line.sku)
                        if (product == null) {
                            unresolved++
                            // Категория из самого события как резерв: сервис её туда
                            // уже положил, поэтому справочник здесь — уточнение,
                            // а не единственный источник.
                            line.category.ifBlank { "без категории" }
                        } else {
                            product.category.ifBlank { "без категории" }
                        }
                    }.distinct()

            out.collect(
                EnrichedOrder(
                    eventId = order.meta.eventId,
                    occurredAtMillis = order.meta.occurredAtMillis,
                    orderId = order.orderId,
                    customerId = order.customerId,
                    customerName = customer?.name ?: "",
                    managerId = customer?.managerId ?: order.managerId,
                    region = customer?.region ?: order.region,
                    totalMinor = order.totalMinor,
                    categories = categories,
                    traceId = order.meta.traceId,
                    unresolvedLines = unresolved,
                ),
            )
        }

        override fun processBroadcastElement(
            reference: Reference,
            ctx: Context,
            out: Collector<EnrichedOrder>,
        ) {
            when (reference) {
                is Reference.Customer -> {
                    val state = ctx.getBroadcastState(customerStateDescriptor)
                    if (reference.info == null) {
                        state.remove(reference.id)
                    } else {
                        state.put(reference.id, reference.info)
                    }
                }

                is Reference.Product -> {
                    val state = ctx.getBroadcastState(productStateDescriptor)
                    if (reference.info == null) {
                        state.remove(reference.sku)
                    } else {
                        state.put(reference.sku, reference.info)
                    }
                }
            }
        }
    }
}

/** Сериализация обогащённого заказа в JSON. */
internal object EnrichedJson {
    fun encode(o: OrderEnrichmentJob.EnrichedOrder): String =
        buildString {
            append('{')
            append("\"event_id\":\"").append(esc(o.eventId)).append("\",")
            append("\"occurred_at_ms\":").append(o.occurredAtMillis).append(',')
            append("\"order_id\":\"").append(esc(o.orderId)).append("\",")
            append("\"customer_id\":\"").append(esc(o.customerId)).append("\",")
            append("\"customer_name\":\"").append(esc(o.customerName)).append("\",")
            append("\"manager_id\":\"").append(esc(o.managerId)).append("\",")
            append("\"region\":\"").append(esc(o.region)).append("\",")
            append("\"total_minor\":").append(o.totalMinor).append(',')
            append("\"categories\":[")
            o.categories.forEachIndexed { i, c ->
                if (i > 0) append(',')
                append('"').append(esc(c)).append('"')
            }
            append("],")
            append("\"trace_id\":\"").append(esc(o.traceId)).append("\",")
            append("\"unresolved_lines\":").append(o.unresolvedLines)
            append('}')
        }

    private fun esc(s: String): String = s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")
}
