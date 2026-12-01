import { OrdersTable } from '@/components/OrdersTable';
import { redirect } from 'next/navigation';
import { auth } from '@/auth';
import { connectRpc, formatMoney, ApiError } from '@/lib/api';
import { canApproveOrders } from '@/lib/roles';
import { ApproveButton } from '@/components/ApproveButton';

/**
 * Список заказов.
 *
 * Фильтрация по менеджеру здесь НЕ делается: orders-svc сам сужает выборку
 * по роли и атрибутам пользователя (applyRowLevelSecurity). Фронтенд,
 * который фильтрует сам, создаёт ложное ощущение защиты.
 */

export const dynamic = 'force-dynamic';

interface Money { amountMinor?: string; currencyCode?: string }

interface Order {
  orderId?: string;
  customerId?: string;
  managerId?: string;
  region?: string;
  warehouseId?: string;
  status?: string;
  total?: Money;
  workflowId?: string;
  createdAt?: string;
}

interface ListOrdersResponse {
  orders?: Order[];
  pageInfo?: { nextCursor?: string; hasMore?: boolean };
}

export default async function OrdersPage() {
  const session = await auth();
  if (!session) redirect('/');
  const roles = (session as unknown as { roles?: string[] }).roles;
  const mayApprove = canApproveOrders(roles);

  let orders: Order[] = [];
  let error: string | null = null;

  try {
    const res = await connectRpc<unknown, ListOrdersResponse>(
      '/bismar.orders.v1.OrderService/ListOrders',
      { page: { limit: 100 } },
    );
    orders = res.orders ?? [];
  } catch (e) {
    error =
      e instanceof ApiError
        ? `api-gateway вернул ошибку: ${e.message}`
        : `Не удалось получить заказы: ${String(e)}`;
  }

  const awaiting = orders.filter(
    (o) => o.status === 'ORDER_STATUS_AWAITING_APPROVAL',
  );

  return (
    <>
      <div className="page-heading"><div><div className="eyebrow">КОММЕРЦИЯ</div><h1>Заказы под контролем<span className="accent-dot">.</span></h1><p>Клиенты, статусы и согласования — в одном рабочем списке</p></div><span className="period-label">До 100 доступных заказов</span></div>
      <div className="cards summary-cards"><div className="card"><span className="label">Загружено заказов</span><span className="value">{error ? '—' : orders.length}</span></div><div className="card"><span className="label">Ждут согласования</span><span className="value">{error ? '—' : awaiting.length}</span></div><div className="card"><span className="label">Сумма в текущем списке</span><span className="value">{error ? '—' : formatMoney(orders.reduce((sum, order) => sum + Number(order.total?.amountMinor ?? 0), 0))}</span></div></div>

      {error && <div className="error-box">{error}</div>}

      {mayApprove && awaiting.length > 0 && (
        <>
          <h3>Ждут вашего одобрения ({awaiting.length})</h3>
          <div className="table-wrap" style={{ marginBottom: 24 }}>
            <table>
              <thead>
                <tr>
                  <th>Заказ</th>
                  <th>Клиент</th>
                  <th className="num">Сумма</th>
                  <th>Решение</th>
                </tr>
              </thead>
              <tbody>
                {awaiting.map((o) => (
                  <tr key={o.orderId}>
                    <td><code>{o.orderId}</code></td>
                    <td>{o.customerId}</td>
                    <td className="num">{formatMoney(o.total?.amountMinor)}</td>
                    <td>
                      <ApproveButton
                        orderId={o.orderId ?? ''}
                        workflowId={o.workflowId ?? ''}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}

      <div className="section-title"><h2>Все заказы</h2><span className="muted">В пределах ваших прав доступа</span></div>
      <OrdersTable orders={orders} unavailable={Boolean(error)} />
    </>
  );
}
