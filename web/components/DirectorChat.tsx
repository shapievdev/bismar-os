'use client';

import { Icon } from './Icon';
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
      <div className="chat-header"><span className="small-tag">BISMAR / AI</span>
        <select
          aria-label="Выберите директора"
          disabled={pending}
          value={director}
          onChange={(e) => {
            setDirector(e.target.value);
            // Смена директора начинает новый разговор: у каждого свой
            // системный промпт и свой набор инструментов.
            setConversationId('');
            setTurns([]);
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
        <div className="chat-intro"><span className="assistant-symbol"><Icon name="chat" size={24} /></span><h2 style={{ marginTop: 24 }}>С чего начнём?</h2><p>Задайте свой вопрос или выберите один из примеров.</p><div className="example-list">{EXAMPLES.map(example => <button key={example} type="button" onClick={() => send(example)} disabled={pending}>{example}<Icon name="arrow" size={16} /></button>)}</div></div>
      )}

      {turns.map((turn, i) => (
        <div key={i}>
          <div className="msg user">
            <span className="message-label">ВЫ</span>{turn.question}
          </div>
          <div className="msg"><span className="message-label">{DIRECTORS.find(item => item.value === director)?.label}</span>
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

              </>
            ) : (
              <div className="badge err">{turn.result.message}</div>
            )}
          </div>
        </div>
      ))}

      {pending && <div className="pending-message" role="status">Директор готовит ответ…</div>}
      <form
        onSubmit={(e) => {
          e.preventDefault();
          send(question);
        }}
        className="chat-composer"
      >
        <input
          aria-label="Вопрос AI-директору"
          value={question}
          onChange={(e) => setQuestion(e.target.value)}
          placeholder="Задайте вопрос директору…"
          disabled={pending}
        />
        <button className="primary" type="submit" disabled={pending || !question.trim()}>
          {pending ? 'Думает…' : 'Спросить'}<Icon name="send" size={16} />
        </button>
      </form>
    </div>
  );
}
