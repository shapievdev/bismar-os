"""Генератор демо-данных для BISMAR AI OS.

Создаёт 10 менеджеров, 3 склада, 1000 товаров, 200 клиентов, план продаж
и историю заказов за два года.

Почему заказы пишутся прямо в Citus, а не через API: двухлетняя история —
это десятки тысяч заказов, и прогонять их через api-gateway с запуском
Temporal-workflow на каждый означало бы создать десятки тысяч workflow.
История — это факт прошлого, а не процесс. Живые заказы, у которых путь
должен быть пройден целиком, создаёт loadgen через публичный API.

Сами события для исторических заказов в outbox НЕ пишутся: Debezium снимет
их построчно из CDC-топиков, и ClickHouse получит историю этим путём.
"""

from __future__ import annotations

import datetime as dt
import math
import os
import random
import sys
import uuid
from dataclasses import dataclass

import psycopg

# Детерминированный seed: повторный запуск даёт те же данные, поэтому
# расхождение в витрине нельзя списать на «другие случайные числа».
SEED = int(os.getenv("SEED_SEED", "20261019"))

REGIONS = ["ЦФО", "СЗФО", "ЮФО", "ПФО", "УрФО", "СФО", "ДФО"]

# Склады и их регионы должны совпадать с измерением region куба stock
# (data/cube/model/cubes/stock.yml): иначе RLS по региону разъедется.
WAREHOUSES = [
    ("WH-001", "Москва, Южные Врата", "ЦФО"),
    ("WH-002", "Санкт-Петербург, Шушары", "СЗФО"),
    ("WH-003", "Казань, Столбище", "ПФО"),
]

CATEGORIES = [
    ("Крепёж", 150, 40_000),
    ("Электроинструмент", 3_500, 250_000),
    ("Ручной инструмент", 400, 35_000),
    ("Расходные материалы", 90, 12_000),
    ("Сварочное оборудование", 8_000, 400_000),
    ("Измерительный инструмент", 1_200, 90_000),
    ("Спецодежда", 600, 25_000),
    ("Пневмоинструмент", 4_000, 180_000),
]

PRODUCT_WORDS = {
    "Крепёж": ["Болт", "Гайка", "Шайба", "Саморез", "Анкер", "Дюбель", "Шпилька"],
    "Электроинструмент": ["Перфоратор", "Шуруповёрт", "Болгарка", "Лобзик", "Фрезер"],
    "Ручной инструмент": ["Молоток", "Ключ", "Пассатижи", "Напильник", "Стамеска"],
    "Расходные материалы": ["Диск", "Сверло", "Бур", "Пилка", "Шлифкруг"],
    "Сварочное оборудование": ["Инвертор", "Полуавтомат", "Горелка", "Редуктор"],
    "Измерительный инструмент": ["Штангенциркуль", "Нивелир", "Дальномер", "Уровень"],
    "Спецодежда": ["Костюм", "Перчатки", "Каска", "Ботинки", "Очки"],
    "Пневмоинструмент": ["Гайковёрт", "Краскопульт", "Пистолет", "Шлифмашина"],
}

MANAGER_NAMES = [
    "Смирнов Алексей",
    "Кузнецова Ольга",
    "Попов Дмитрий",
    "Волкова Ирина",
    "Соколов Михаил",
    "Новикова Татьяна",
    "Морозов Андрей",
    "Лебедева Светлана",
    "Козлов Сергей",
    "Павлова Наталья",
]

COMPANY_FORMS = ["ООО", "АО", "ИП", "ПАО"]
COMPANY_WORDS = [
    "СтройМонтаж",
    "ТехноСервис",
    "ПромСнаб",
    "МастерГрупп",
    "ИнструментТорг",
    "РемСтрой",
    "ГлавТехника",
    "СпецКомплект",
    "УралДеталь",
    "СибирьСнаб",
    "ВолгаПром",
    "СеверТех",
    "ЮгМонтаж",
    "ЦентрИнструмент",
    "АльфаСтрой",
]


@dataclass
class Product:
    sku: str
    name: str
    category: str
    price_minor: int
    cost_minor: int


@dataclass
class Customer:
    customer_id: str
    name: str
    inn: str
    manager_id: str
    region: str
    discount_bp: int


def log(msg: str) -> None:
    print(f"seed: {msg}", flush=True)


def build_managers(rng: random.Random, count: int) -> list[tuple[str, str, str]]:
    out = []
    for i in range(count):
        manager_id = f"MGR-{i + 1:03d}"
        name = MANAGER_NAMES[i % len(MANAGER_NAMES)]
        # Первые два менеджера закреплены за ЦФО и СЗФО: именно их логины
        # (manager1, manager2) заданы в realm Keycloak, и smoke-тесты
        # проверяют RLS на них.
        region = REGIONS[0] if i == 0 else REGIONS[1] if i == 1 else rng.choice(REGIONS)
        out.append((manager_id, name, region))
    return out


def build_products(rng: random.Random, count: int) -> list[Product]:
    out: list[Product] = []
    for i in range(count):
        category, price_lo, price_hi = CATEGORIES[i % len(CATEGORIES)]
        word = rng.choice(PRODUCT_WORDS[category])
        size = rng.choice(["M6", "M8", "M10", "12 мм", "18 В", "230 мм", "XL", '1/2"'])
        brand = rng.choice(["Bismar", "ProLine", "TechMax", "Standard", "Industrial"])
        price = rng.randint(price_lo, price_hi)
        # Наценка 18–65 %: себестоимость выводится из цены, а не наоборот,
        # чтобы маржа всегда была положительной и тест
        # assert_revenue_matches_orders имел смысл.
        markup = rng.uniform(1.18, 1.65)
        cost = int(price / markup)
        out.append(
            Product(
                sku=f"SKU-{i + 1:06d}",
                name=f"{word} {size} {brand}",
                category=category,
                price_minor=price,
                cost_minor=cost,
            )
        )
    return out


def build_customers(
    rng: random.Random, count: int, managers: list[tuple[str, str, str]]
) -> list[Customer]:
    out: list[Customer] = []
    for i in range(count):
        manager_id, _, region = managers[i % len(managers)]
        form = rng.choice(COMPANY_FORMS)
        word = rng.choice(COMPANY_WORDS)
        suffix = rng.choice(["", "-Плюс", " Групп", " Трейд", ""])
        # Скидка кратна 50 б.п. (0.5 %): так считают в реальных спецусловиях,
        # и округление при расчёте цены остаётся предсказуемым.
        discount = rng.choice([0, 0, 0, 150, 250, 300, 500, 750])
        out.append(
            Customer(
                customer_id=f"CUST-{i + 1:05d}",
                name=f'{form} "{word}{suffix}"',
                inn=f"{rng.randint(1000000000, 9999999999)}",
                manager_id=manager_id,
                region=region,
                discount_bp=discount,
            )
        )
    return out


def seasonality(day: dt.date) -> float:
    """Сезонный коэффициент спроса.

    Строительный инструмент продаётся волной: пик весной и в начале осени,
    спад в январе. Без сезонности модель прогноза спроса (этап 5) училась бы
    на шуме, а витрина `gld_seasonality` (этап 3) была бы бессмысленной.
    """
    doy = day.timetuple().tm_yday
    spring = math.exp(-((doy - 130) ** 2) / (2 * 45**2))
    autumn = math.exp(-((doy - 255) ** 2) / (2 * 35**2))
    base = 0.55
    return base + 0.75 * spring + 0.55 * autumn


def apply_discount(price_minor: int, discount_bp: int) -> int:
    """Та же формула, что в catalog-svc ApplyDiscount и в макросе dbt.

    Три реализации одной формулы — цена за то, что она применяется в трёх
    средах (Go, SQL, Python). Все три округляют half-up на целых числах,
    поэтому цена в заказе и маржа в витрине совпадают до копейки.
    """
    if discount_bp <= 0:
        return price_minor
    if discount_bp >= 10000:
        return 0
    return price_minor - (price_minor * discount_bp + 5000) // 10000


def main() -> int:
    dsn = os.getenv("PG_DSN")
    if not dsn:
        log("ОШИБКА: не задан PG_DSN")
        return 1

    n_products = int(os.getenv("SEED_PRODUCTS", "1000"))
    n_customers = int(os.getenv("SEED_CUSTOMERS", "200"))
    n_managers = int(os.getenv("SEED_MANAGERS", "10"))
    history_years = int(os.getenv("SEED_HISTORY_YEARS", "2"))

    rng = random.Random(SEED)

    managers = build_managers(rng, n_managers)
    products = build_products(rng, n_products)
    customers = build_customers(rng, n_customers, managers)

    today = dt.date.today()
    start = today - dt.timedelta(days=365 * history_years)

    log(f"подключаюсь к Citus, seed={SEED}")
    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM products")
            existing = cur.fetchone()[0]
            if existing > 0:
                log(
                    f"в products уже {existing} строк — повторный seed пропущен. "
                    "Чтобы пересоздать данные: make clean && make up-core && make seed"
                )
                return 0

        log(f"справочники: {len(managers)} менеджеров, {len(WAREHOUSES)} складов")
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO managers (manager_id, full_name, region) VALUES (%s, %s, %s)",
                managers,
            )
            cur.executemany(
                "INSERT INTO warehouses (warehouse_id, name, region) VALUES (%s, %s, %s)",
                WAREHOUSES,
            )

        log(f"товары: {len(products)}")
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO products
                       (sku, name, category, price_minor, cost_minor, unit)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                [(p.sku, p.name, p.category, p.price_minor, p.cost_minor, "шт") for p in products],
            )

        log(f"клиенты: {len(customers)}")
        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO customers
                       (customer_id, name, inn, manager_id, region, discount_bp)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                [
                    (c.customer_id, c.name, c.inn, c.manager_id, c.region, c.discount_bp)
                    for c in customers
                ],
            )
        conn.commit()

        log("остатки по складам")
        stock_rows = []
        for wh_id, _, _ in WAREHOUSES:
            # Не каждый товар есть на каждом складе: 70 % ассортимента.
            for p in products:
                if rng.random() > 0.70:
                    continue
                stock_rows.append((wh_id, p.sku, rng.randint(20, 4000), 0))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO stock (warehouse_id, sku, quantity, reserved) VALUES (%s, %s, %s, %s)",
                stock_rows,
            )
        conn.commit()
        log(f"остатки: {len(stock_rows)} позиций")

        log(f"история заказов за {history_years} года")
        orders_written = 0
        items_written = 0
        day = start
        order_batch: list[tuple] = []
        item_batch: list[tuple] = []

        while day <= today:
            # Выходные тише рабочих дней — иначе дневные агрегаты выглядят
            # неестественно ровными.
            weekday_factor = 0.25 if day.weekday() >= 5 else 1.0
            expected = 14 * seasonality(day) * weekday_factor
            n_orders = max(0, int(rng.gauss(expected, expected * 0.3)))

            for _ in range(n_orders):
                customer = rng.choice(customers)
                warehouse = rng.choice(WAREHOUSES)[0]
                order_id = f"ORD-{uuid.UUID(int=rng.getrandbits(128), version=4)}"
                created = dt.datetime.combine(
                    day,
                    dt.time(hour=rng.randint(8, 19), minute=rng.randint(0, 59)),
                    tzinfo=dt.UTC,
                )

                n_lines = rng.randint(1, 8)
                chosen = rng.sample(products, n_lines)
                total = 0
                lines = []
                for line_no, product in enumerate(chosen, start=1):
                    qty = rng.randint(1, 30)
                    price = apply_discount(product.price_minor, customer.discount_bp)
                    total += price * qty
                    lines.append(
                        (
                            order_id,
                            customer.customer_id,
                            line_no,
                            product.sku,
                            qty,
                            price,
                            product.cost_minor,
                        )
                    )

                # Исторические заказы почти все закрыты; небольшая доля
                # отменённых нужна, чтобы фильтр по статусам в витрине
                # что-то реально отфильтровывал.
                status = (
                    "CANCELLED"
                    if rng.random() < 0.04
                    else ("SHIPPED" if day < today - dt.timedelta(days=7) else "CONFIRMED")
                )

                order_batch.append(
                    (
                        order_id,
                        customer.customer_id,
                        customer.manager_id,
                        customer.region,
                        warehouse,
                        status,
                        total,
                        created,
                        created,
                    )
                )
                item_batch.append(lines)
                orders_written += 1
                items_written += len(lines)

            # Пишем партиями: 50 000 отдельных INSERT-ов в распределённую
            # таблицу — это 50 000 распределённых транзакций.
            if len(order_batch) >= 2000:
                flush(conn, order_batch, item_batch)
                order_batch, item_batch = [], []
                log(f"  … {orders_written} заказов")

            day += dt.timedelta(days=1)

        if order_batch:
            flush(conn, order_batch, item_batch)

        log(f"заказы: {orders_written}, позиций: {items_written}")

        log("план продаж")
        plan_rows = []
        month = dt.date(start.year, start.month, 1)
        while month <= today:
            for region in REGIONS:
                for category, _, _ in CATEGORIES:
                    # План ставится «от факта прошлого года плюс рост»,
                    # поэтому коэффициент сезонности здесь тот же.
                    base = 2_500_000 * seasonality(month)
                    plan_rows.append(
                        (month, region, category, None, int(base * rng.uniform(0.8, 1.2)))
                    )
            # План по менеджерам — только для первых двух, на которых
            # построены smoke-тесты RLS.
            for manager_id, _, region in managers[:2]:
                for category, _, _ in CATEGORIES:
                    base = 400_000 * seasonality(month)
                    plan_rows.append(
                        (month, region, category, manager_id, int(base * rng.uniform(0.8, 1.2)))
                    )
            month = (month + dt.timedelta(days=32)).replace(day=1)

        with conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO sales_plan
                       (period_month, region, category, manager_id, plan_minor)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (period_month, region, category, manager_id) DO NOTHING""",
                plan_rows,
            )
        conn.commit()
        log(f"план: {len(plan_rows)} строк")

    log("готово")
    return 0


def flush(conn, order_batch: list[tuple], item_batch: list[list[tuple]]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO orders
                   (order_id, customer_id, manager_id, region, warehouse_id,
                    status, total_minor, created_at, updated_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            order_batch,
        )
        flat = [line for lines in item_batch for line in lines]
        cur.executemany(
            """INSERT INTO order_items
                   (order_id, customer_id, line_no, sku, quantity, price_minor, cost_minor)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            flat,
        )
    conn.commit()


if __name__ == "__main__":
    sys.exit(main())
