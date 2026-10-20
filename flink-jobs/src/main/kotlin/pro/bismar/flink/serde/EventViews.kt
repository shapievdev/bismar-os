package pro.bismar.flink.serde

import com.google.protobuf.Descriptors
import com.google.protobuf.Message

// Типизированные обёртки над DynamicMessage.
//
// Классы событий не генерируются (см. build.gradle.kts), поэтому поля читаются
// по имени. Чтобы это не превратилось в россыпь строковых литералов по всей
// джобе, доступ к полям собран здесь, и он ПАДАЕТ С ИМЕНЕМ ПОЛЯ, если поля
// нет в схеме: молчаливый ноль вместо выручки — худший возможный исход
// в аналитическом слое.

/** Ошибка несоответствия сообщения ожидаемой схеме. */
class SchemaMismatchException(
    message: String,
) : RuntimeException(message)

/** Читает обязательное поле, падая с понятным сообщением, если его нет. */
private fun Message.field(name: String): Any {
    val descriptor: Descriptors.FieldDescriptor =
        descriptorForType.findFieldByName(name)
            ?: throw SchemaMismatchException(
                "в сообщении ${descriptorForType.fullName} нет поля «$name». " +
                    "Схема в Schema Registry разошлась с ожиданиями джобы: " +
                    "проверьте proto/bismar/events/v1/events.proto и зарегистрированную версию",
            )
    return getField(descriptor)
}

/** Читает необязательное поле; null, если поля нет в схеме. */
private fun Message.optionalField(name: String): Any? {
    val descriptor = descriptorForType.findFieldByName(name) ?: return null
    return getField(descriptor)
}

private fun Message.str(name: String): String = field(name) as String

private fun Message.long(name: String): Long =
    when (val v = field(name)) {
        is Long -> v

        is Int -> v.toLong()

        else -> throw SchemaMismatchException(
            "поле «$name» в ${descriptorForType.fullName} имеет тип ${v::class.simpleName}, ожидалось целое",
        )
    }

private fun Message.nested(name: String): Message? = optionalField(name) as? Message

private fun Message.repeated(name: String): List<Message> {
    val descriptor = descriptorForType.findFieldByName(name) ?: return emptyList()
    @Suppress("UNCHECKED_CAST")
    return getField(descriptor) as List<Message>
}

/** Деньги: во всей платформе хранятся в копейках целым числом. */
private fun Message.moneyMinor(name: String): Long = nested(name)?.long("amount_minor") ?: 0L

/** Время события в миллисекундах от epoch. */
private fun Message.timestampMillis(name: String): Long {
    val ts = nested(name) ?: return 0L
    val seconds = ts.long("seconds")
    val nanos = (ts.optionalField("nanos") as? Int ?: 0).toLong()
    return seconds * 1_000 + nanos / 1_000_000
}

/** Общая часть всех событий. */
data class EventMeta(
    val eventId: String,
    val eventType: String,
    val occurredAtMillis: Long,
    val producer: String,
    val traceId: String,
) {
    companion object {
        fun from(message: Message): EventMeta {
            val meta =
                message.nested("meta")
                    ?: throw SchemaMismatchException(
                        "в сообщении ${message.descriptorForType.fullName} нет поля «meta»",
                    )
            return EventMeta(
                eventId = meta.str("event_id"),
                eventType = meta.str("event_type"),
                occurredAtMillis = meta.timestampMillis("occurred_at"),
                producer = meta.str("producer"),
                traceId = meta.optionalField("trace_id") as? String ?: "",
            )
        }
    }
}

/** Позиция заказа в событии. */
data class OrderLine(
    val sku: String,
    val category: String,
    val quantity: Long,
    val priceMinor: Long,
    val costMinor: Long,
) {
    val revenueMinor: Long get() = quantity * priceMinor
    val costTotalMinor: Long get() = quantity * costMinor
    val marginMinor: Long get() = revenueMinor - costTotalMinor
}

/** Событие создания заказа. */
data class OrderCreated(
    val meta: EventMeta,
    val orderId: String,
    val customerId: String,
    val managerId: String,
    val region: String,
    val warehouseId: String,
    val totalMinor: Long,
    val lines: List<OrderLine>,
) {
    companion object {
        fun from(message: Message): OrderCreated =
            OrderCreated(
                meta = EventMeta.from(message),
                orderId = message.str("order_id"),
                customerId = message.str("customer_id"),
                managerId = message.optionalField("manager_id") as? String ?: "",
                region = message.optionalField("region") as? String ?: "",
                warehouseId = message.optionalField("warehouse_id") as? String ?: "",
                totalMinor = message.moneyMinor("total"),
                lines =
                    message.repeated("items").map { item ->
                        OrderLine(
                            sku = item.str("sku"),
                            category = item.optionalField("category") as? String ?: "",
                            quantity = item.long("quantity"),
                            priceMinor = item.moneyMinor("price"),
                            costMinor = item.moneyMinor("cost"),
                        )
                    },
            )

        /**
         * Отбор по типу события: в топике bismar.orders.events лежат
         * и OrderCreated, и OrderConfirmed, и OrderCancelled. Джоба агрегатов
         * считает только созданные заказы, иначе один заказ посчитался бы
         * дважды — при создании и при подтверждении.
         */
        fun isOrderCreated(message: Message): Boolean = message.descriptorForType.name == "OrderCreated"
    }
}

/** Событие подтверждения заказа. */
data class OrderConfirmed(
    val meta: EventMeta,
    val orderId: String,
    val customerId: String,
    val approvedBy: String,
    val totalMinor: Long,
) {
    companion object {
        fun from(message: Message): OrderConfirmed =
            OrderConfirmed(
                meta = EventMeta.from(message),
                orderId = message.str("order_id"),
                customerId = message.str("customer_id"),
                approvedBy = message.optionalField("approved_by") as? String ?: "",
                totalMinor = message.moneyMinor("total"),
            )

        fun isOrderConfirmed(message: Message): Boolean = message.descriptorForType.name == "OrderConfirmed"
    }
}

/** Имя типа сообщения — используется для маршрутизации в джобах. */
val Message.messageTypeName: String get() = descriptorForType.name
