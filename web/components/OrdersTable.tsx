'use client';

import { useState } from 'react';
import { Icon } from './Icon';

export interface OrderRow {
  orderId?: string; customerId?: string; managerId?: string; region?: string;
  warehouseId?: string; status?: string;
  total?: { amountMinor?: string; currencyCode?: string };
  workflowId?: string; createdAt?: string;
}
const statuses: Record<string, { text: string; cls: string }> = {
  ORDER_STATUS_NEW: { text: 'Новый', cls: '' },
  ORDER_STATUS_RESERVED: { text: 'Зарезервирован', cls: '' },
  ORDER_STATUS_AWAITING_APPROVAL: { text: 'Ждёт одобрения', cls: 'warn' },
  ORDER_STATUS_CONFIRMED: { text: 'Подтверждён', cls: 'ok' },
  ORDER_STATUS_SHIPPED: { text: 'Отгружен', cls: 'ok' },
  ORDER_STATUS_CANCELLED: { text: 'Отменён', cls: 'err' },
};
export function OrdersTable({ orders, unavailable = false }: { orders: OrderRow[]; unavailable?: boolean }) {
  const [search, setSearch] = useState('');
  const [status, setStatus] = useState('');
  const visible = orders.filter(order => (!status || order.status === status) &&
    [order.orderId, order.customerId, order.managerId, order.region].some(value => value?.toLocaleLowerCase('ru-RU').includes(search.toLocaleLowerCase('ru-RU'))));
  return <section aria-label="Список доступных заказов">
    <div className="table-toolbar"><label className="search-field"><Icon name="search" size={17} /><input aria-label="Поиск по заказам" placeholder="Номер, клиент или менеджер…" value={search} onChange={event => setSearch(event.target.value)} /></label>
      <select aria-label="Статус заказа" value={status} onChange={event => setStatus(event.target.value)}><option value="">Все статусы</option>{Object.entries(statuses).map(([key, value]) => <option key={key} value={key}>{value.text}</option>)}</select>
    </div>
    <div className="table-wrap"><table><thead><tr><th>Заказ / Клиент</th><th>Менеджер</th><th>Регион</th><th>Склад</th><th>Статус</th><th className="num">Сумма</th></tr></thead><tbody>
      {visible.length === 0 && <tr><td colSpan={6} className="empty-cell">{unavailable ? 'Данные временно недоступны' : orders.length === 0 ? 'Заказов пока нет' : 'По вашему запросу ничего не найдено'}</td></tr>}
      {visible.map(order => { const state = statuses[order.status ?? ''] ?? { text: order.status ?? '—', cls: '' }; return <tr key={order.orderId}><td><strong>{order.orderId}</strong><div className="muted">{order.customerId}</div></td><td>{order.managerId ?? '—'}</td><td>{order.region ?? '—'}</td><td>{order.warehouseId ?? '—'}</td><td><span className={`badge ${state.cls}`}>{state.text}</span></td><td className="num">{order.total?.amountMinor === undefined ? '—' : new Intl.NumberFormat('ru-RU', { style: 'currency', currency: order.total.currencyCode || 'RUB', maximumFractionDigits: 0 }).format(Number(order.total.amountMinor) / 100)}</td></tr>; })}
    </tbody></table></div><p className="table-count" aria-live="polite">Показано {visible.length} из {orders.length} загруженных заказов</p>
  </section>;
}
