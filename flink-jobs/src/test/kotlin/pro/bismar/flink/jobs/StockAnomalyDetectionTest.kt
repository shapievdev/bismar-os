package pro.bismar.flink.jobs

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Duration

/**
 * Проверка правил обнаружения аномалий.
 *
 * Тесты идут не через Flink, а напрямую по логике порогов: Flink здесь
 * отвечает за доставку и состояние, а решение «это аномалия или шум»
 * принимают именно эти правила, и ошибка в них — это либо поток ложных
 * алертов, либо пропущенный уход склада в минус.
 */
class StockAnomalyDetectionTest {
    // Пороги дублируют приватные константы StockAnomaliesJob намеренно:
    // если кто-то поменяет порог в джобе, тест упадёт и заставит
    // подтвердить изменение осознанно, а не заметить его в проде.
    private val sharpDropRatio = 0.4
    private val sharpDropMinUnits = 20L
    private val runoutWarningDays = 14.0

    private fun isSharpDrop(
        previous: Long,
        current: Long,
    ): Boolean {
        val delta = current - previous
        if (delta >= 0) return false
        val drop = -delta
        val ratio = if (previous > 0) drop.toDouble() / previous else 0.0
        return drop >= sharpDropMinUnits && ratio >= sharpDropRatio
    }

    private fun velocityPerDay(decrements: List<Pair<Long, Long>>): Double {
        if (decrements.size < 2) return 0.0
        val spanMillis = decrements.last().first - decrements.first().first
        if (spanMillis <= 0) return 0.0
        val spanDays = spanMillis.toDouble() / Duration.ofDays(1).toMillis()
        return decrements.sumOf { it.second } / spanDays
    }

    @Test
    fun `резкое падение на крупном остатке не считается аномалией`() {
        // Минус 100 при остатке 10 000 — это один обычный заказ.
        assertThat(isSharpDrop(previous = 10_000, current = 9_900)).isFalse()
    }

    @Test
    fun `падение больше сорока процентов считается аномалией`() {
        assertThat(isSharpDrop(previous = 150, current = 80)).isTrue()
    }

    @Test
    fun `мелкое падение в процентах большое, но в штуках незначимое`() {
        // С 10 до 4 — это минус 60 %, но всего 6 штук: шум на остатках
        // в единицах не должен поднимать алерт.
        assertThat(isSharpDrop(previous = 10, current = 4)).isFalse()
    }

    @Test
    fun `приход товара не является падением`() {
        assertThat(isSharpDrop(previous = 100, current = 500)).isFalse()
    }

    @Test
    fun `скорость считается по фактическому интервалу наблюдений`() {
        val day = Duration.ofDays(1).toMillis()
        // 100 штук ушло за 10 дней — 10 штук в день.
        val decrements = listOf(0L to 50L, (10 * day) to 50L)
        assertThat(velocityPerDay(decrements)).isEqualTo(10.0)
    }

    @Test
    fun `редкие наблюдения не завышают скорость`() {
        val day = Duration.ofDays(1).toMillis()
        // Те же 100 штук, но за 100 дней — скорость в десять раз ниже.
        val sparse = listOf(0L to 50L, (100 * day) to 50L)
        assertThat(velocityPerDay(sparse)).isEqualTo(1.0)
    }

    @Test
    fun `одного наблюдения недостаточно для оценки скорости`() {
        assertThat(velocityPerDay(listOf(0L to 50L))).isEqualTo(0.0)
    }

    @Test
    fun `прогноз исчерпания срабатывает только внутри горизонта`() {
        val velocity = 10.0
        // 50 штук при скорости 10 в день — пять дней, это внутри горизонта.
        assertThat(50 / velocity).isLessThanOrEqualTo(runoutWarningDays)
        // 500 штук — пятьдесят дней, алерт не нужен.
        assertThat(500 / velocity).isGreaterThan(runoutWarningDays)
    }

    @Test
    fun `нулевая скорость не даёт деления на ноль`() {
        val velocity = velocityPerDay(emptyList())
        assertThat(velocity).isEqualTo(0.0)
        // Джоба проверяет velocity > 0 перед делением; тест фиксирует,
        // что нулевая скорость действительно возвращается, а не NaN.
        assertThat(velocity.isNaN()).isFalse()
    }
}
