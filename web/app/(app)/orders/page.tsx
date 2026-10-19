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

const STATUS_LABELS: Record<string, { text: string; cls: string }> = {
  ORDER_STATUS_NEW: { text: 'новый', cls: '' },
  ORDER_STATUS_RESERVED: { text: 'остаток зарезервирован', cls: '' },
  ORDER_STATUS_AWAITING_APPROVAL: { text: 'ждёт одобрения', cls: 'warn' },
  ORDER_STATUS_CONFIRMED: { text: 'подтверждён', cls: 'ok' },
  ORDER_STATUS_SHIPPED: { text: 'отгружен', cls: 'ok' },
  ORDER_STATUS_CANCELLED: { text: 'отменён', cls: 'err' },
};

export default async function OrdersPage() {
  const session = await auth();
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
      <h2>Заказы</h2>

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

      <h3>Все доступные заказы</h3>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Заказ</th>
              <th>Клиент</th>
              <th>Менеджер</th>
              <th>Регион</th>
              <th>Склад</th>
              <th>Статус</th>
              <th className="num">Сумма</th>
            </tr>
          </thead>
          <tbody>
            {orders.length === 0 && !error && (
              <tr>
                <td colSpan={7} className="muted">
                  Заказов нет. Создайте их через make seed или make load.
                </td>
              </tr>
            )}
            {orders.map((o) => {
              const st = STATUS_LABELS[o.status ?? ''] ?? {
                text: o.status ?? '—',
                cls: '',
              };
              return (
                <tr key={o.orderId}>
                  <td><code>{o.orderId}</code></td>
                  <td>{o.customerId}</td>
                  <td>{o.managerId}</td>
                  <td>{o.region}</td>
                  <td>{o.warehouseId}</td>
                  <td><span className={`badge ${st.cls}`}>{st.text}</span></td>
                  <td className="num">{formatMoney(o.total?.amountMinor)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </>
  );
}
