'use client';

import { useState, useTransition } from 'react';
import { askDirector, type AskResult } from '@/app/actions';

const DIRECTORS = [
  { value: 'DIRECTOR_KIND_COMMERCIAL', label: 'Коммерческий директор' },
  { value: 'DIRECTOR_KIND_FINANCE', label: 'Финансовый директор' },
  { value: 'DIRECTOR_KIND_LOGISTICS', label: 'Директор логистики' },
];

const EXAMPLES = [
  'Какая выручка за прошлую неделю по регионам и почему есть отклонение от плана?',
  'Что делать с возвратом от клиента по регламенту?',
  'Какие позиции закончатся в течение двух недель?',
];

interface Turn {
  question: string;
  result: AskResult;
}

export function DirectorChat() {
  const [director, setDirector] = useState(DIRECTORS[0]!.value);
  const [question, setQuestion] = useState('');
  const [turns, setTurns] = useState<Turn[]>([]);
  const [conversationId, setConversationId] = useState('');
  const [pending, startTransition] = useTransition();

  const send = (text: string) => {
    const q = text.trim();
    if (!q) return;
    setQuestion('');
    startTransition(async () => {
      const result = await askDirector(director, q, conversationId);
      // Идентификатор разговора приходит от сервиса: без него каждый
      // следующий вопрос начинал бы диалог заново.
      const next = (result as AskResult & { conversationId?: string }).conversationId;
      if (next) setConversationId(next);
      setTurns((prev) => [...prev, { question: q, result }]);
    });
  };

  return (
    <div className="chat">
      <div className="row">
        <select
          value={director}
          onChange={(e) => {
            setDirector(e.target.value);
            // Смена директора начинает новый разговор: у каждого свой
            // системный промпт и свой набор инструментов.
            setConversationId('');
            setTurns([]);
          }}
          style={{
            font: 'inherit',
            padding: '6px 10px',
            background: 'var(--surface-2)',
            color: 'var(--text)',
            border: '1px solid var(--border)',
            borderRadius: 8,
          }}
        >
          {DIRECTORS.map((d) => (
            <option key={d.value} value={d.value}>
              {d.label}
            </option>
          ))}
        </select>
      </div>

      {turns.length === 0 && (
        <div className="msg">
          <div className="muted" style={{ marginBottom: 8 }}>Примеры вопросов:</div>
          {EXAMPLES.map((ex) => (
            <div key={ex} style={{ marginBottom: 6 }}>
              <button type="button" onClick={() => send(ex)} disabled={pending}>
                {ex}
              </button>
            </div>
          ))}
        </div>
      )}

      {turns.map((turn, i) => (
        <div key={i}>
          <div className="msg user">
            <strong>Вы:</strong> {turn.question}
          </div>
          <div className="msg">
            {turn.result.ok ? (
              <>
                <div style={{ whiteSpace: 'pre-wrap' }}>{turn.result.answer}</div>

                {turn.result.metrics && turn.result.metrics.length > 0 && (
                  <div className="refs">
                    <strong>Цифры из Cube:</strong>
                    {turn.result.metrics.map((m, j) => (
                      <div key={j}>
                        {m.measure} = {m.value}
                      </div>
                    ))}
                  </div>
                )}

                {turn.result.knowledge && turn.result.knowledge.length > 0 && (
                  <div className="refs">
                    <strong>Источники из базы знаний:</strong>
                    {turn.result.knowledge.map((k, j) => (
                      <div key={j}>
                        {k.document}
                        {k.section ? ` · ${k.section}` : ''}
                      </div>
                    ))}
                  </div>
                )}

                {turn.result.model && (
                  <div className="refs">
                    модель {turn.result.model}, токенов: вход{' '}
                    {turn.result.inputTokens ?? 0}, выход {turn.result.outputTokens ?? 0}
                  </div>
                )}
              </>
            ) : (
              <div className="badge err">{turn.result.message}</div>
            )}
          </div>
        </div>
      ))}

      <form
        onSubmit={(e) => {
          e.preventDefault();
          send(question);
        }}
        className="row"
      >
        <input
          value={question}
          onChange={(e) => setQuestion(e.target.value)}
          placeholder="Задайте вопрос директору…"
          disabled={pending}
          style={{
            flex: 1,
            font: 'inherit',
            padding: '8px 12px',
            background: 'var(--surface)',
            color: 'var(--text)',
            border: '1px solid var(--border)',
            borderRadius: 8,
          }}
        />
        <button className="primary" type="submit" disabled={pending || !question.trim()}>
          {pending ? 'Думает…' : 'Спросить'}
        </button>
      </form>
    </div>
  );
}
