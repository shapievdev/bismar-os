package pro.bismar.flink.sink

import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.flink.api.connector.sink2.Sink
import org.apache.flink.api.connector.sink2.SinkWriter
import org.apache.flink.api.connector.sink2.WriterInitContext
import java.io.IOException
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.Properties

private val LOG = KotlinLogging.logger {}

/**
 * Sink в ClickHouse на Flink Sink V2 API.
 *
 * ПОЧЕМУ СВОЙ, А НЕ ГОТОВЫЙ
 * `org.apache.flink:flink-connector-jdbc` опубликован максимум как
 * `3.4.0-1.20` — только под Flink 1.20. Под Flink 2.x официального
 * JDBC-коннектора нет вообще. Сторонний flink-connector-clickhouse — не
 * официальный артефакт проекта, что запрещено правилом 3 ТЗ.
 * Подробно: docs/adr/0013-flink-version-pinning.md
 *
 * КАК ОБЕСПЕЧИВАЕТСЯ ИДЕМПОТЕНТНОСТЬ
 * Sink НЕ транзакционный: ClickHouse не поддерживает распределённые
 * транзакции, поэтому двухфазный коммит здесь невозможен в принципе.
 * Вместо этого ровно-однократность достигается на стороне приёмника:
 *
 *  1. ключ сортировки целевой таблицы — ReplacingMergeTree по event_id
 *     или по границе окна, то есть по значению, которое Flink пересоздаёт
 *     детерминированно при восстановлении из чекпоинта;
 *  2. `insert_deduplicate=1` в профиле пользователя ClickHouse отбрасывает
 *     повторный идентичный блок ещё до записи;
 *  3. колонка версии даёт ReplacingMergeTree однозначное правило, какая
 *     из двух одинаковых строк актуальна.
 *
 * То есть при повторной обработке после сбоя строки могут быть вставлены
 * второй раз, но запрос с FINAL и мерж их схлопнут. smoke-stream проверяет
 * это, перезапуская TaskManager под нагрузкой и сверяя счётчики.
 *
 * БАТЧИ И FLUSH
 * `flush` вызывается Flink перед каждым чекпоинтом. Это и есть точка
 * согласования: после успешного flush всё, что было прочитано до барьера
 * чекпоинта, уже в ClickHouse. Без этого после восстановления терялся бы
 * незаписанный буфер.
 */
class ClickHouseSink<T>(
    private val jdbcUrl: String,
    private val user: String,
    private val password: String,
    private val insertSql: String,
    private val batchSize: Int = 500,
    private val maxRetries: Int = 5,
    private val binder: StatementBinder<T>,
) : Sink<T> {
    /** Привязка значения к параметрам PreparedStatement. Сериализуемая. */
    fun interface StatementBinder<T> : java.io.Serializable {
        fun bind(
            statement: PreparedStatement,
            value: T,
        )
    }

    override fun createWriter(context: WriterInitContext): SinkWriter<T> =
        ClickHouseWriter(jdbcUrl, user, password, insertSql, batchSize, maxRetries, binder, context)

    private class ClickHouseWriter<T>(
        private val jdbcUrl: String,
        private val user: String,
        private val password: String,
        private val insertSql: String,
        private val batchSize: Int,
        private val maxRetries: Int,
        private val binder: StatementBinder<T>,
        context: WriterInitContext,
    ) : SinkWriter<T> {
        private val rowsWritten =
            context
                .metricGroup()
                .addGroup("bismar")
                .counter("clickhouse_rows_written")
        private val flushFailures =
            context
                .metricGroup()
                .addGroup("bismar")
                .counter("clickhouse_flush_failures")

        private var connection: Connection = open()
        private var statement: PreparedStatement = connection.prepareStatement(insertSql)
        private var pending = 0

        private fun open(): Connection {
            val props =
                Properties().apply {
                    setProperty("user", user)
                    setProperty("password", password)
                    // Асинхронные вставки на стороне ClickHouse не включаем:
                    // sink сам батчирует, а async_insert добавил бы второй,
                    // невидимый Flink буфер — и flush перестал бы означать
                    // «данные записаны».
                    setProperty("async_insert", "0")
                    setProperty("wait_for_async_insert", "1")
                    setProperty("socket_timeout", "60000")
                }
            val conn = DriverManager.getConnection(jdbcUrl, props)
            conn.autoCommit = true
            return conn
        }

        override fun write(
            element: T,
            context: SinkWriter.Context,
        ) {
            binder.bind(statement, element)
            statement.addBatch()
            pending++
            if (pending >= batchSize) {
                flushBatch()
            }
        }

        override fun flush(endOfInput: Boolean) {
            // Вызывается Flink перед чекпоинтом. Пустой батч — не ошибка:
            // в окне могло не быть событий.
            if (pending > 0) {
                flushBatch()
            }
        }

        private fun flushBatch() {
            var attempt = 0
            while (true) {
                try {
                    val results = statement.executeBatch()
                    rowsWritten.inc(results.size.toLong())
                    statement.clearBatch()
                    pending = 0
                    return
                } catch (e: SQLException) {
                    attempt++
                    flushFailures.inc()
                    if (attempt > maxRetries) {
                        // Исчерпали попытки: бросаем, чтобы Flink откатился
                        // к последнему чекпоинту. Проглотить ошибку здесь
                        // означало бы потерять данные молча.
                        throw IOException(
                            "ClickHouse: не удалось записать батч из $pending строк " +
                                "после $maxRetries попыток (SQL: ${insertSql.take(80)}…)",
                            e,
                        )
                    }
                    val backoffMs = 500L * (1L shl (attempt - 1))
                    LOG.warn(e) {
                        "ClickHouse: батч не записался (попытка $attempt из $maxRetries), " +
                            "повтор через $backoffMs мс"
                    }
                    Thread.sleep(backoffMs)
                    reconnect()
                }
            }
        }

        /**
         * Пересоздаёт соединение. Нужно потому, что после сетевой ошибки
         * соединение остаётся в неопределённом состоянии, и повтор на нём
         * падает с той же ошибкой независимо от доступности сервера.
         */
        private fun reconnect() {
            runCatching { statement.close() }
            runCatching { connection.close() }
            connection = open()
            statement = connection.prepareStatement(insertSql)
            pending = 0
        }

        override fun close() {
            runCatching { if (pending > 0) flushBatch() }
                .onFailure { LOG.error(it) { "ClickHouse: финальный flush не удался" } }
            runCatching { statement.close() }
            runCatching { connection.close() }
        }
    }
}
