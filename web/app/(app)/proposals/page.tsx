import Link from 'next/link';
import { Icon } from '@/components/Icon';
import { redirect } from 'next/navigation';
import { auth } from '@/auth';
import { listProposals, type Proposal } from '@/app/actions';
import { canDecideProposals } from '@/lib/roles';
import { ProposalDecision } from '@/components/ProposalDecision';

/**
 * Предложения ИИ-директоров.
 *
 * Отдельная страница, а не только карточка в чате: предложение живёт
 * в Temporal-workflow до трёх суток, и решать его может другой человек
 * в другое время.
 */

export const dynamic = 'force-dynamic';

const DIRECTOR_LABELS: Record<string, string> = {
  DIRECTOR_KIND_COMMERCIAL: 'Коммерческий директор',
  DIRECTOR_KIND_FINANCE: 'Финансовый директор',
  DIRECTOR_KIND_LOGISTICS: 'Директор логистики',
};

const ACTION_LABELS: Record<string, string> = {
  replenish_stock: 'пополнение остатка',
  review_customer_terms: 'пересмотр условий клиента',
  review_stock: 'проверка остатка',
  escalate_anomaly: 'эскалация аномалии',
};

const STATUS_LABELS: Record<string, { text: string; cls: string }> = {
  PROPOSAL_STATUS_AWAITING_APPROVAL: { text: 'ждёт решения', cls: 'warn' },
  PROPOSAL_STATUS_APPROVED: { text: 'одобрено', cls: 'ok' },
  PROPOSAL_STATUS_REJECTED: { text: 'отклонено', cls: 'err' },
  PROPOSAL_STATUS_EXECUTED: { text: 'выполнено', cls: 'ok' },
  PROPOSAL_STATUS_FAILED: { text: 'выполнение не удалось', cls: 'err' },
};

function formatPayload(json?: string): string {
  if (!json || json === '{}') return '';
  try {
    const parsed = JSON.parse(json) as Record<string, unknown>;
    return Object.entries(parsed)
      .map(([key, value]) => `${key}: ${String(value)}`)
      .join(', ');
  } catch {
    return json;
  }
}

function ProposalCard({ proposal, mayDecide }: { proposal: Proposal; mayDecide: boolean }) {
  const status = STATUS_LABELS[proposal.status] ?? { text: proposal.status, cls: '' };
  const payload = formatPayload(proposal.payloadJson);

  return (
    <div className="card proposal-card">
      <div className="row" style={{ justifyContent: 'space-between' }}>
        <strong>{proposal.title}</strong>
        <span className={`badge ${status.cls}`}>{status.text}</span>
      </div>
      <div className="proposal-meta">
        {DIRECTOR_LABELS[proposal.director] ?? proposal.director}
        {' · '}
        {ACTION_LABELS[proposal.actionType] ?? proposal.actionType}
        {proposal.createdAt ? ` · ${new Date(proposal.createdAt).toLocaleString('ru-RU')}` : ''}
      </div>
      <p style={{ whiteSpace: 'pre-wrap', marginBottom: 10 }}>{proposal.rationale}</p>
      {payload && (
        <div className="muted" style={{ marginBottom: 10 }}>
          Параметры: <code>{payload}</code>
        </div>
      )}
      {proposal.workflowId ? (
        <div className="muted" style={{ marginBottom: 10 }}>
          workflow: <code>{proposal.workflowId}</code>
        </div>
      ) : (
        // Пустой workflow_id означает, что запуск не удался: предложение
        // видно, но автоматическое выполнение после одобрения
        // не произойдёт. Молчать об этом нельзя.
        <div className="badge err" style={{ marginBottom: 10 }}>
          workflow не запущен: после одобрения действие придётся выполнить вручную
        </div>
      )}
      {proposal.status === 'PROPOSAL_STATUS_AWAITING_APPROVAL' &&
        (mayDecide ? (
          <ProposalDecision proposalId={proposal.proposalId} />
        ) : (
          <div className="muted">
            Решение принимает директор или генеральный директор.
          </div>
        ))}
    </div>
  );
}

export default async function ProposalsPage() {
  const session = await auth();
  if (!session) redirect('/');
  const roles = (session as unknown as { roles?: string[] }).roles;
  const mayDecide = canDecideProposals(roles);

  const pending = await listProposals('PROPOSAL_STATUS_AWAITING_APPROVAL');
  // Статус не задан — приходят все: по закрытым предложениям видно,
  // что именно было одобрено и кем.
  const history = await listProposals('PROPOSAL_STATUS_UNSPECIFIED');

  const decided = history.proposals.filter(
    (p) => p.status !== 'PROPOSAL_STATUS_AWAITING_APPROVAL',
  );

  return (
    <>
      <div className="page-heading"><div><div className="eyebrow">ЦЕНТР РЕШЕНИЙ</div><h1>Идея AI. Решение за вами<span className="accent-dot">.</span></h1><p>Предложения директоров и история согласований</p></div><Link href="/chat" className="button primary">Обсудить с AI<Icon name="arrow" size={16} /></Link></div>
      <div className="cards summary-cards"><div className="card"><span className="label">Ждут вашего решения</span><span className="value">{pending.ok ? pending.proposals.length : '—'}</span></div><div className="card"><span className="label">Решены в загруженной истории</span><span className="value">{history.ok ? decided.length : '—'}</span></div><div className="card"><span className="label">Контроль изменений</span><span className="value" style={{ fontSize: 19 }}>Всегда у человека</span></div></div>
      {!pending.ok && <div className="error-box">{pending.message}</div>}

      {!history.ok && <div className="error-box" role="alert">{history.message}</div>}
      <h3>Ждут решения ({pending.proposals.length})</h3>
      {pending.proposals.length === 0 && pending.ok && (
        <div className="empty-state"><Icon name="check" size={28} /><h3>Всё спокойно. Новых предложений нет.</h3><p>Попросите AI-директора разобрать ситуацию и предложить действие. Оно появится здесь для вашего согласования.</p><Link className="button secondary" href="/chat">Перейти к AI-директору<Icon name="arrow" size={16} /></Link></div>
      )}
      {pending.proposals.map((p) => (
        <ProposalCard key={p.proposalId} proposal={p} mayDecide={mayDecide} />
      ))}

      {decided.length > 0 && (
        <>
          <h3 style={{ marginTop: 24 }}>Решённые ({decided.length})</h3>
          {decided.map((p) => (
            <ProposalCard key={p.proposalId} proposal={p} mayDecide={false} />
          ))}
        </>
      )}
    </>
  );
}
