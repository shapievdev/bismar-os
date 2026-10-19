'use client';

import { useState, useTransition } from 'react';
import { approveOrder } from '@/app/actions';

/**
 * Кнопки «Одобрить / Отклонить».
 *
 * Отправляют сигнал в Temporal через серверное действие. useTransition
 * нужен, чтобы кнопка блокировалась на время запроса: двойной клик послал бы
 * второй сигнал в тот же workflow, а второй сигнал при уже принятом решении
 * просто потерялся бы — лучше его не отправлять.
 */
export function ApproveButton({
  orderId,
  workflowId,
}: {
  orderId: string;
  workflowId: string;
}) {
  const [pending, startTransition] = useTransition();
  const [result, setResult] = useState<{ ok: boolean; message: string } | null>(null);

  const decide = (approved: boolean) => {
    startTransition(async () => {
      const comment = approved ? 'одобрено в веб-интерфейсе' : 'отклонено в веб-интерфейсе';
      setResult(await approveOrder(orderId, workflowId, approved, comment));
    });
  };

  if (result) {
    return (
      <span className={`badge ${result.ok ? 'ok' : 'err'}`}>{result.message}</span>
    );
  }

  return (
    <span className="row">
      <button
        className="primary"
        disabled={pending}
        onClick={() => decide(true)}
        type="button"
      >
        {pending ? '…' : 'Одобрить'}
      </button>
      <button className="danger" disabled={pending} onClick={() => decide(false)} type="button">
        Отклонить
      </button>
    </span>
  );
}
