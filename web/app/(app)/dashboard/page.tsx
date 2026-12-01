import Link from 'next/link';
import { Icon } from '@/components/Icon';
import { redirect } from 'next/navigation';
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
  if (!session) redirect('/');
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

  const money = (value: number | undefined) => error || value === undefined ? '—' : formatMoney(value * 100);
  const number = (value: number | undefined) => error || value === undefined ? '—' : formatNumber(value);
  const execution = plan['plan_execution.execution_percent'];
  const progress = Math.min(100, Math.max(0, execution ?? 0));
  const maxRevenue = Math.max(1, ...top.map(row => row['sales.revenue'] ?? 0));

  return (
    <>
      <div className="page-heading">
        <div><div className="eyebrow">ОБЗОР БИЗНЕСА</div><h1>Всё важное. В одном месте<span className="accent-dot">.</span></h1><p>{ROLE_TITLES[role] ?? role} · Продажи, план и операционные показатели</p></div>
        <span className="period-label"><Icon name="clock" size={16} /> Продажи за 30 дней</span>
      </div>
      {error && <div className="error-box" role="alert">{error}<p>Не удалось получить показатели. Попробуйте обновить страницу позже.</p></div>}
      <div className="dashboard-grid">
        <section className="panel sales-panel">
          <div className="panel-heading"><div><span className="eyebrow">КОММЕРЦИЯ</span><h2>Продажи в фокусе</h2></div><Link className="icon-button" href="/orders" aria-label="Перейти к заказам"><Icon name="arrow" /></Link></div>
          <div className="headline-metric"><span className="metric-caption">Выручка</span><strong>{money(sales['sales.revenue'])}</strong><span className="muted">Подтверждённые и отгруженные заказы</span></div>
          <div className="sales-secondary"><div><span className="metric-caption">Заказов</span><strong>{number(sales['sales.orders_count'])}</strong></div><div><span className="metric-caption">Средний чек</span><strong>{money(sales['sales.average_order_value'])}</strong></div>{showMargin && <div><span className="metric-caption">Маржа</span><strong>{money(sales['sales.margin'])}</strong></div>}</div>
          <div className="category-chart"><div className="section-caption"><span>Распределение выручки</span><span>По категориям</span></div>
            {top.length === 0 ? <div className="empty-state compact">Нет данных по категориям за выбранный период.</div> : top.map(row => <div className="category-row" key={row['sales.category']}><div><span>{row['sales.category']}</span><strong>{money(row['sales.revenue'])}</strong></div><div className="strip-track" role="img" aria-label={`${row['sales.category']}: ${money(row['sales.revenue'])}`}><span style={{ width: `${Math.max(0, (row['sales.revenue'] ?? 0) / maxRevenue * 100)}%` }} /></div></div>)}
          </div>
        </section>
        <section className="panel assistant-panel">
          <div className="panel-heading"><span className="assistant-symbol"><Icon name="chat" size={24} /></span><span className="small-tag">AI · ПОМОЩНИК</span></div>
          <div><h2>От цифр —<br />к решениям.</h2><p>Обсудите продажи, найдите причину отклонения или проверьте регламент с AI-директором.</p></div>
          <div className="assistant-topics"><Link href="/chat">Что влияет на выручку?<Icon name="arrow" size={16} /></Link><Link href="/chat">Какие товары заканчиваются?<Icon name="arrow" size={16} /></Link></div>
          <Link href="/chat" className="button primary">Открыть диалог <Icon name="arrow" size={16} /></Link>
          <span className="assistant-footnote">Изменения — только после вашего одобрения</span>
        </section>
        <section className="panel plan-panel">
          <div className="panel-heading"><div><span className="eyebrow">ТЕКУЩИЙ МЕСЯЦ</span><h2>Выполнение плана</h2></div><Icon name="dashboard" /></div>
          <div className="plan-layout"><div className="plan-gauge" role="img" aria-label={`Выполнение плана: ${execution === undefined || error ? 'нет данных' : execution.toFixed(1) + '%'}`}>
            <svg viewBox="0 0 200 120" aria-hidden="true"><defs><linearGradient id="plan-gradient"><stop stopColor="var(--lavender)" /><stop offset="1" stopColor="var(--sand)" /></linearGradient></defs><path className="gauge-track" d="M20 104a80 80 0 0 1 160 0" pathLength="100" /><path className="gauge-value" d="M20 104a80 80 0 0 1 160 0" pathLength="100" strokeDasharray={`${error ? 0 : progress} 100`} /></svg>
            <div><strong>{execution === undefined || error ? '—' : execution.toFixed(1) + '%'}</strong><span>региональный план</span></div>
          </div><div className="plan-details"><div><span>План</span><strong>{money(plan['plan_execution.plan'])}</strong></div><div><span>Факт</span><strong>{money(plan['plan_execution.fact'])}</strong></div></div></div>
        </section>
        <section className="panel operations-panel"><div className="panel-heading"><div><span className="eyebrow">{showStock ? 'ЛОГИСТИКА' : 'РАБОЧИЙ ПРОЦЕСС'}</span><h2>{showStock ? 'На складе' : 'Следующий шаг'}</h2></div><Icon name={showStock ? 'stock' : 'orders'} /></div>
          {showStock ? <><div className="operations-value">{money(stock['stock.stock_value'])}</div><p className="muted">Стоимость текущих остатков</p><div className="stock-bottom"><span className="stock-symbol"><Icon name="stock" size={32} /></span><div><strong>{number(stock['stock.sku_count'])}</strong><span>позиций в наличии</span></div></div></> : <><p className="muted">Все доступные заказы и их статусы — в едином рабочем списке.</p><Link className="button secondary" href="/orders">Перейти к заказам<Icon name="arrow" size={16} /></Link></>}
        </section>
      </div>
      <div className="section-title"><div><span className="eyebrow">СТРУКТУРА ПРОДАЖ</span><h2>Категории в деталях</h2></div><span className="muted">За последние 30 дней</span></div>
      <div className="table-wrap"><table><thead><tr><th>Категория</th><th className="num">Выручка</th>{showMargin && <th className="num">Маржинальность</th>}</tr></thead><tbody>{top.length === 0 && <tr><td colSpan={showMargin ? 3 : 2} className="empty-cell">Показателей пока нет</td></tr>}{top.map(row => <tr key={row['sales.category']}><td><span className="table-category-dot" />{row['sales.category']}</td><td className="num">{money(row['sales.revenue'])}</td>{showMargin && <td className="num">{row['sales.margin_percent'] === undefined ? '—' : row['sales.margin_percent'].toFixed(1) + ' %'}</td>}</tr>)}</tbody></table></div>
    </>
  );
}
