'use client';

import { useState, useTransition } from 'react';
import { decideProposal } from '@/app/actions';

/**
 * Решение по предложению агента с обязательным комментарием при отказе.
 *
 * Комментарий при отказе требуется не для формы: отклонённое предложение
 * без причины ничего не говорит ни агенту, ни следующему человеку,
 * который увидит то же предложение завтра.
 */
export function ProposalDecision({ proposalId }: { proposalId: string }) {
  const [pending, startTransition] = useTransition();
  const [comment, setComment] = useState('');
  const [result, setResult] = useState<{ ok: boolean; message: string } | null>(null);
  const [needsReason, setNeedsReason] = useState(false);

  const decide = (approved: boolean) => {
    if (!approved && comment.trim() === '') {
      setNeedsReason(true);
      return;
    }
    setNeedsReason(false);
    startTransition(async () => {
      setResult(
        await decideProposal(
          proposalId,
          approved,
          comment.trim() || 'одобрено в веб-интерфейсе без комментария',
        ),
      );
    });
  };

  if (result) {
    return <span className={`badge ${result.ok ? 'ok' : 'err'}`}>{result.message}</span>;
  }

  return (
    <div>
      <input
        type="text"
        aria-label="Комментарий к решению"
        disabled={pending}
        value={comment}
        placeholder="Комментарий (обязателен при отказе)"
        onChange={(e) => setComment(e.target.value)}
        style={{ width: '100%', marginBottom: 8 }}
      />
      {needsReason && (
        <div className="badge err" style={{ marginBottom: 8 }}>
          Укажите причину отказа
        </div>
      )}
      <span className="row">
        <button
          className="primary"
          disabled={pending}
          onClick={() => decide(true)}
          type="button"
        >
          {pending ? '…' : 'Одобрить'}
        </button>
        <button
          className="danger"
          disabled={pending}
          onClick={() => decide(false)}
          type="button"
        >
          Отклонить
        </button>
      </span>
    </div>
  );
}
