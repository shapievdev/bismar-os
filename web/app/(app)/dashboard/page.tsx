import { auth } from '@/auth';
import { cubeQuery, formatMoney, formatNumber, ApiError } from '@/lib/api';
import { ROLE, hasAnyRole, primaryRole, ROLE_TITLES } from '@/lib/roles';

/**
 * Сводка по роли пользователя.
 *
 * Все цифры берутся из Cube, а не из SQL: Cube применяет row-level security
 * из того же JWT, поэтому менеджер видит выручку только своих клиентов,
 * и то же самое ограничение действует в списке заказов и у AI-директора.
 * Это и есть смысл единого слоя метрик — одна цифра, один источник.
 */

export const dynamic = 'force-dynamic';

interface SalesRow {
  'sales.revenue'?: number;
  'sales.margin'?: number;
  'sales.orders_count'?: number;
  'sales.average_order_value'?: number;
  'sales.margin_percent'?: number;
}

interface PlanRow {
  'plan_execution.plan'?: number;
  'plan_execution.fact'?: number;
  'plan_execution.execution_percent'?: number;
}

interface StockRow {
  'stock.stock_value'?: number;
  'stock.sku_count'?: number;
}

interface TopRow {
  'sales.category'?: string;
  'sales.revenue'?: number;
  'sales.margin_percent'?: number;
}

export default async function DashboardPage() {
  const session = await auth();
  const s = session as unknown as { roles?: string[] };
  const role = primaryRole(s.roles);

  let sales: SalesRow = {};
  let plan: PlanRow = {};
  let stock: StockRow = {};
  let top: TopRow[] = [];
  let error: string | null = null;

  try {
    const [salesRes, planRes, stockRes, topRes] = await Promise.all([
      cubeQuery<SalesRow>({
        measures: [
          'sales.revenue',
          'sales.margin',
          'sales.orders_count',
          'sales.average_order_value',
          'sales.margin_percent',
        ],
        timeDimensions: [{ dimension: 'sales.order_date', dateRange: 'Last 30 days' }],
      }),
      cubeQuery<PlanRow>({
        measures: ['plan_execution.plan', 'plan_execution.fact', 'plan_execution.execution_percent'],
        filters: [{ member: 'plan_execution.level', operator: 'equals', values: ['регион'] }],
        timeDimensions: [{ dimension: 'plan_execution.period_month', dateRange: 'This month' }],
      }),
      cubeQuery<StockRow>({
        measures: ['stock.stock_value', 'stock.sku_count'],
      }),
      cubeQuery<TopRow>({
        measures: ['sales.revenue', 'sales.margin_percent'],
        dimensions: ['sales.category'],
        timeDimensions: [{ dimension: 'sales.order_date', dateRange: 'Last 30 days' }],
        order: { 'sales.revenue': 'desc' },
        limit: 8,
      }),
    ]);

    sales = salesRes.data[0] ?? {};
    plan = planRes.data[0] ?? {};
    stock = stockRes.data[0] ?? {};
    top = topRes.data;
  } catch (e) {
    // Пустая сводка без объяснения — худший вариант: непонятно, то ли
    // данных нет, то ли Cube недоступен.
    error =
      e instanceof ApiError
        ? `Cube недоступен или отказал: ${e.message}`
        : `Не удалось получить метрики: ${String(e)}`;
  }

  const showMargin = hasAnyRole(s.roles, [
    ROLE.ADMIN, ROLE.CEO, ROLE.COMMERCIAL_DIRECTOR, ROLE.FINANCE_DIRECTOR, ROLE.ANALYST,
  ]);
  const showStock = hasAnyRole(s.roles, [
    ROLE.ADMIN, ROLE.CEO, ROLE.LOGISTICS_DIRECTOR, ROLE.WAREHOUSE, ROLE.ANALYST,
  ]);

  return (
    <>
      <h2>Сводка · {ROLE_TITLES[role] ?? role}</h2>

      {error && (
        <div className="error-box">
          {error}
          <code>
            Проверьте: make up-core завершился, make seed выполнен,
            dbt собрал витрины (make dbt-build).
          </code>
        </div>
      )}

      <h3>Продажи за 30 дней</h3>
      <div className="cards">
        <div className="card">
          <div className="label">Выручка</div>
          <div className="value">{formatMoney((sales['sales.revenue'] ?? 0) * 100)}</div>
          <div className="hint">подтверждённые и отгруженные заказы</div>
        </div>
        <div className="card">
          <div className="label">Заказов</div>
          <div className="value">{formatNumber(sales['sales.orders_count'])}</div>
        </div>
        <div className="card">
          <div className="label">Средний чек</div>
          <div className="value">
            {formatMoney((sales['sales.average_order_value'] ?? 0) * 100)}
          </div>
        </div>
        {showMargin && (
          <div className="card">
            <div className="label">Маржа</div>
            <div className="value">{formatMoney((sales['sales.margin'] ?? 0) * 100)}</div>
            <div className="hint">
              маржинальность {(sales['sales.margin_percent'] ?? 0).toFixed(1)} %
            </div>
          </div>
        )}
      </div>

      <h3>Выполнение плана, текущий месяц</h3>
      <div className="cards">
        <div className="card">
          <div className="label">План</div>
          <div className="value">{formatMoney((plan['plan_execution.plan'] ?? 0) * 100)}</div>
        </div>
        <div className="card">
          <div className="label">Факт</div>
          <div className="value">{formatMoney((plan['plan_execution.fact'] ?? 0) * 100)}</div>
        </div>
        <div className="card">
          <div className="label">Выполнение</div>
          <div className="value">
            {(plan['plan_execution.execution_percent'] ?? 0).toFixed(1)} %
          </div>
          <div className="hint">региональный уровень плана</div>
        </div>
      </div>

      {showStock && (
        <>
          <h3>Остатки</h3>
          <div className="cards">
            <div className="card">
              <div className="label">Стоимость остатков</div>
              <div className="value">{formatMoney((stock['stock.stock_value'] ?? 0) * 100)}</div>
            </div>
            <div className="card">
              <div className="label">Позиций в наличии</div>
              <div className="value">{formatNumber(stock['stock.sku_count'])}</div>
            </div>
          </div>
        </>
      )}

      <h3>Категории по выручке</h3>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Категория</th>
              <th className="num">Выручка</th>
              {showMargin && <th className="num">Маржинальность</th>}
            </tr>
          </thead>
          <tbody>
            {top.length === 0 && (
              <tr>
                <td colSpan={showMargin ? 3 : 2} className="muted">
                  Нет данных. Выполните make seed и make dbt-build.
                </td>
              </tr>
            )}
            {top.map((r) => (
              <tr key={r['sales.category'] ?? 'n/a'}>
                <td>{r['sales.category']}</td>
                <td className="num">{formatMoney((r['sales.revenue'] ?? 0) * 100)}</td>
                {showMargin && (
                  <td className="num">{(r['sales.margin_percent'] ?? 0).toFixed(1)} %</td>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}
