package pro.bismar.flink.serde

import org.apache.avro.Schema

/**
 * Avro-схемы CDC-топиков.
 *
 * ConfluentRegistryAvroDeserializationSchema требует схему **читателя**:
 * схему писателя он берёт из реестра по id в сообщении и выполняет
 * резолюцию. Поэтому здесь описаны только те поля, которые джобам реально
 * нужны — добавление колонки в таблицу не ломает джобу, а её удаление
 * падает громко и понятно.
 *
 * Это та же идея, что и в EventViews для Protobuf: схема живёт в реестре,
 * а код объявляет минимальный контракт чтения.
 */
object AvroSchemas {
    private val parser get() = Schema.Parser()

    /**
     * Схема чтения CDC-топика остатков.
     *
     * Все поля, кроме ключевых, объявлены с default: если Debezium
     * не прислал `__ts_ms` (например, при снимке), резолюция подставит
     * значение по умолчанию, а не упадёт.
     */
    fun stockCdc(): Schema =
        parser.parse(
            """
            {
              "type": "record",
              "name": "StockCdc",
              "namespace": "pro.bismar.flink.read",
              "fields": [
                {"name": "warehouse_id", "type": "string"},
                {"name": "sku", "type": "string"},
                {"name": "quantity", "type": "long", "default": 0},
                {"name": "reserved", "type": "long", "default": 0},
                {"name": "__op", "type": ["null", "string"], "default": null},
                {"name": "__ts_ms", "type": ["null", "long"], "default": null},
                {"name": "__deleted", "type": ["null", "string"], "default": null}
              ]
            }
            """.trimIndent(),
        )

    /** Схема чтения CDC-топика товаров: нужна для обогащения категорией. */
    fun productsCdc(): Schema =
        parser.parse(
            """
            {
              "type": "record",
              "name": "ProductsCdc",
              "namespace": "pro.bismar.flink.read",
              "fields": [
                {"name": "sku", "type": "string"},
                {"name": "name", "type": ["null", "string"], "default": null},
                {"name": "category", "type": ["null", "string"], "default": null},
                {"name": "__op", "type": ["null", "string"], "default": null},
                {"name": "__ts_ms", "type": ["null", "long"], "default": null},
                {"name": "__deleted", "type": ["null", "string"], "default": null}
              ]
            }
            """.trimIndent(),
        )

    /** Схема чтения CDC-топика клиентов: нужна для обогащения заказа. */
    fun customersCdc(): Schema =
        parser.parse(
            """
            {
              "type": "record",
              "name": "CustomersCdc",
              "namespace": "pro.bismar.flink.read",
              "fields": [
                {"name": "customer_id", "type": "string"},
                {"name": "name", "type": ["null", "string"], "default": null},
                {"name": "manager_id", "type": ["null", "string"], "default": null},
                {"name": "region", "type": ["null", "string"], "default": null},
                {"name": "__op", "type": ["null", "string"], "default": null},
                {"name": "__ts_ms", "type": ["null", "long"], "default": null},
                {"name": "__deleted", "type": ["null", "string"], "default": null}
              ]
            }
            """.trimIndent(),
        )
}
