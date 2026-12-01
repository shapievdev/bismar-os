import { DirectorChat } from '@/components/DirectorChat';

export default function ChatPage() {
  return <>
    <div className="page-heading"><div><div className="eyebrow">ИНТЕЛЛЕКТУАЛЬНЫЙ ПОМОЩНИК</div><h1>Давайте разберёмся<span className="accent-dot">.</span></h1><p>Три директора. Общие данные. Ваш следующий шаг.</p></div><span className="period-label">AI-директор</span></div>
    <div className="chat-layout"><DirectorChat /><aside className="chat-guide"><h3>Больше контекста.<br />Точнее решение.</h3><div className="guide-item"><strong>01 / Бизнес в цифрах</strong><p>Укажите период, регион или категорию, чтобы получить предметный ответ.</p></div><div className="guide-item"><strong>02 / Проверенные источники</strong><p>Если сервис вернёт метрики и регламенты, они появятся рядом с ответом.</p></div><div className="guide-item"><strong>03 / Решение принимает человек</strong><p>AI может подготовить предложение. Для изменения данных нужно ваше одобрение.</p></div></aside></div>
  </>;
}
