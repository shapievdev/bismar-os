"""OpenAI-совместимая заглушка LLM для работы без GPU и без внешних ключей.

ЧТО ЗДЕСЬ НАСТОЯЩЕЕ, А ЧТО ПОДДЕЛКА

Настоящее:
  * эмбеддинги. Считаются по-настоящему, на CPU, моделью
    intfloat/multilingual-e5-small через sentence-transformers.
    Семантический поиск по базе знаний работает полноценно: Qdrant
    получает реальные векторы, и «найти регламент по смыслу вопроса»
    действительно работает.
  * tool calling. Заглушка разбирает переданные схемы инструментов
    и возвращает валидный tool_call с аргументами, выведенными
    из вопроса. Поэтому агентный цикл в ai-directors-svc выполняется
    целиком: запрос метрик в Cube, поиск в Qdrant, вызов прогноза.
  * учёт токенов. Считается по фактической длине текста, поэтому
    метрики расхода в LiteLLM и спаны в Tempo не пустые.

Подделка:
  * формулировки текстового ответа. Они собираются из шаблонов
    по результатам вызванных инструментов. Цифры в ответе — настоящие,
    из Cube; ссылки на регламенты — настоящие, из Qdrant; а связный
    текст вокруг них — шаблон.

То есть проверяется вся механика платформы, кроме качества языковой
модели. Переключение на реальную модель — одна переменная окружения
(LLM_BACKEND_MODE=openai или профиль gpu), код сервисов не меняется.

Заглушка ДЕТЕРМИНИРОВАНА: один и тот же запрос даёт один и тот же ответ.
Это сделано осознанно — smoke-тест, который сравнивает цифру в ответе
агента с цифрой из Cube, не должен падать из-за того, что модель
сформулировала иначе.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
import uuid
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

LOG = logging.getLogger("llm-stub")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())

EMBED_MODEL_NAME = os.getenv("EMBED_CPU_MODEL", "intfloat/multilingual-e5-small")
EMBED_DIM = int(os.getenv("EMBED_DIM", "384"))

app = FastAPI(
    title="BISMAR LLM stub",
    description=(
        "Детерминированная OpenAI-совместимая заглушка. Эмбеддинги "
        "настоящие (CPU), tool calling настоящий, формулировки шаблонные."
    ),
    version="1.0.0",
)

# Модель эмбеддингов загружается лениво: загрузка занимает ~20 секунд
# и ~120 МБ памяти, а эндпоинт /v1/chat/completions её не использует.
_embedder: Any = None


def embedder() -> Any:
    # Осознанный ленивый синглтон: модель эмбеддингов грузится
    # один раз и переживает запросы.
    global _embedder
    if _embedder is None:
        from sentence_transformers import SentenceTransformer

        LOG.info("загружаю модель эмбеддингов %s (это занимает ~20 с)", EMBED_MODEL_NAME)
        _embedder = SentenceTransformer(EMBED_MODEL_NAME)
        actual_dim = _embedder.get_sentence_embedding_dimension()
        if actual_dim != EMBED_DIM:
            # Расхождение размерности ломает Qdrant на вставке, причём
            # с невнятной ошибкой. Лучше упасть здесь.
            raise RuntimeError(
                f"модель {EMBED_MODEL_NAME} даёт {actual_dim} измерений, "
                f"а EMBED_DIM={EMBED_DIM}. Приведите их в соответствие: "
                "коллекция Qdrant создаётся с размерностью EMBED_DIM."
            )
        LOG.info("модель загружена, размерность %d", actual_dim)
    return _embedder


# ---------------------------------------------------------------------------
# Схемы OpenAI API
# ---------------------------------------------------------------------------


class ChatMessage(BaseModel):
    role: str
    content: str | None = None
    name: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    tool_call_id: str | None = None


class ChatRequest(BaseModel):
    model: str
    messages: list[ChatMessage]
    tools: list[dict[str, Any]] | None = None
    tool_choice: Any | None = None
    temperature: float | None = None
    max_tokens: int | None = None
    stream: bool = False


class EmbeddingRequest(BaseModel):
    model: str
    input: str | list[str]


class ModelsResponse(BaseModel):
    object: str = "list"
    data: list[dict[str, Any]] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Выбор инструмента
# ---------------------------------------------------------------------------

# Ключевые слова, по которым заглушка решает, какой инструмент вызвать.
# Это не «понимание» — это сопоставление по словарю. Но для проверки
# агентного цикла нужно именно детерминированное и предсказуемое
# поведение: в smoke-тесте вопрос про выручку обязан привести к вызову
# query_metrics, иначе тест проверяет случайность.
TOOL_KEYWORDS: dict[str, tuple[str, ...]] = {
    "query_metrics": (
        "выручк",
        "маржа",
        "маржинальн",
        "план",
        "выполнени",
        "средний чек",
        "заказов",
        "оборот",
        "продаж",
        "отклонени",
        "остатк",
        "сколько",
        "какая",
        "какой",
        "динамик",
        "рост",
    ),
    "search_knowledge": (
        "регламент",
        "правил",
        "порядок",
        "можно ли",
        "как оформ",
        "возврат",
        "спецуслови",
        "скидк",
        "лимит",
        "отсрочк",
        "инструкц",
        "положено",
        "что делать",
        "политик",
        "закупк",
        "маркетплейс",
    ),
    "forecast_demand": (
        "прогноз",
        "закончитс",
        "хватит",
        "спрос",
        "потребност",
        "сколько закуп",
        "пополн",
    ),
    "propose_action": (
        "предлож",
        "создай",
        "оформи",
        "запусти",
        "измени",
        "установи",
        "надо сделать",
        "что предпринять",
    ),
}


def available_tools(request: ChatRequest) -> dict[str, dict[str, Any]]:
    """Инструменты, объявленные вызывающей стороной, по имени."""
    tools: dict[str, dict[str, Any]] = {}
    for tool in request.tools or []:
        function = tool.get("function") or {}
        name = function.get("name")
        if name:
            tools[name] = function
    return tools


def last_user_question(request: ChatRequest) -> str:
    for message in reversed(request.messages):
        if message.role == "user" and message.content:
            return message.content
    return ""


def already_called(request: ChatRequest) -> set[str]:
    """Инструменты, вызванные в этом диалоге.

    Нужно, чтобы цикл завершался: без этого заглушка бесконечно
    запрашивала бы один и тот же инструмент, и агент крутился бы
    до предела итераций.
    """
    called: set[str] = set()
    for message in request.messages:
        for call in message.tool_calls or []:
            name = (call.get("function") or {}).get("name")
            if name:
                called.add(name)
        if message.role == "tool" and message.name:
            called.add(message.name)
    return called


def choose_tool(request: ChatRequest) -> tuple[str, dict[str, Any]] | None:
    """Выбирает инструмент и аргументы, либо None — пора отвечать текстом."""
    tools = available_tools(request)
    if not tools:
        return None

    question = last_user_question(request).lower()
    called = already_called(request)

    scored: list[tuple[int, str]] = []
    for name, keywords in TOOL_KEYWORDS.items():
        if name not in tools or name in called:
            continue
        score = sum(1 for kw in keywords if kw in question)
        if score:
            scored.append((score, name))

    if not scored:
        return None

    scored.sort(key=lambda pair: (-pair[0], pair[1]))
    chosen = scored[0][1]
    return chosen, build_arguments(chosen, question, tools[chosen])


def build_arguments(tool: str, question: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Собирает аргументы вызова, опираясь на схему инструмента.

    Аргументы выводятся из вопроса простыми правилами, но проверяются
    по объявленной схеме: если инструмент требует поле, которого правила
    не дали, подставляется значение по умолчанию из схемы. Иначе агент
    получил бы невалидный вызов — а это уже не «шаблонный текст»,
    а сломанный контракт.
    """
    properties = ((schema.get("parameters") or {}).get("properties")) or {}
    required = ((schema.get("parameters") or {}).get("required")) or []
    args: dict[str, Any] = {}

    if tool == "query_metrics":
        args["measure"] = detect_measure(question)
        args["dimension"] = detect_dimension(question)
        args["date_range"] = detect_date_range(question)

    elif tool == "search_knowledge":
        # Запрос поиска — сам вопрос: эмбеддинги настоящие, поэтому
        # семантический поиск отработает корректно без переформулировки.
        args["query"] = question[:500]
        args["limit"] = 3

    elif tool == "forecast_demand":
        sku = re.search(r"SKU-\d+", question, re.IGNORECASE)
        args["sku"] = sku.group(0).upper() if sku else ""
        horizon = re.search(r"(\d+)\s*дн", question)
        args["horizon_days"] = int(horizon.group(1)) if horizon else 14

    elif tool == "propose_action":
        args["action_type"] = "review_stock"
        args["title"] = "Предложение по итогам анализа"
        args["rationale"] = (
            "Сформировано по запросу пользователя на основании метрик и регламентов."
        )

    # Добираем обязательные поля, которых правила не дали.
    for field in required:
        if field in args and args[field] not in ("", None):
            continue
        spec = properties.get(field) or {}
        args[field] = spec.get("default", default_for_type(spec.get("type")))

    return {k: v for k, v in args.items() if k in properties or not properties}


def default_for_type(type_name: str | None) -> Any:
    return {
        "string": "",
        "integer": 0,
        "number": 0,
        "boolean": False,
        "array": [],
        "object": {},
    }.get(type_name or "string", "")


def detect_measure(question: str) -> str:
    if "маржинальн" in question:
        return "sales.margin_percent"
    if "маржа" in question or "маржу" in question:
        return "sales.margin"
    if "средний чек" in question:
        return "sales.average_order_value"
    if "план" in question or "выполнени" in question:
        return "plan_execution.execution_percent"
    if "остатк" in question or "склад" in question:
        return "stock.stock_value"
    if "заказов" in question or "количество заказ" in question:
        return "sales.orders_count"
    return "sales.revenue"


def detect_dimension(question: str) -> str:
    if "регион" in question:
        return "sales.region"
    if "категор" in question:
        return "sales.category"
    if "менеджер" in question:
        return "sales.manager_id"
    if "склад" in question:
        return "stock.warehouse_id"
    return ""


def detect_date_range(question: str) -> str:
    if "вчера" in question:
        return "yesterday"
    if "недел" in question:
        return "last 7 days"
    if "месяц" in question:
        return "last 30 days"
    if "квартал" in question:
        return "last 90 days"
    if "год" in question:
        return "last 365 days"
    return "last 30 days"


# ---------------------------------------------------------------------------
# Сборка текстового ответа
# ---------------------------------------------------------------------------


def collect_tool_results(request: ChatRequest) -> list[tuple[str, Any]]:
    """Результаты вызванных инструментов в порядке появления."""
    results: list[tuple[str, Any]] = []
    for message in request.messages:
        if message.role != "tool" or not message.content:
            continue
        try:
            payload = json.loads(message.content)
        except json.JSONDecodeError:
            payload = message.content
        results.append((message.name or "unknown", payload))
    return results


def compose_answer(request: ChatRequest) -> str:
    """Собирает текст ответа из результатов инструментов.

    Формулировки шаблонные, но ВСЕ цифры и ссылки берутся из фактических
    результатов инструментов. Заглушка ничего не придумывает: если
    инструмент не вернул значение, об этом говорится прямо.
    """
    question = last_user_question(request)
    results = collect_tool_results(request)

    if not results:
        return (
            "Не удалось получить данные для ответа: ни один инструмент "
            "не вернул результат. Проверьте доступность Cube и Qdrant.\n\n"
            "(Ответ сформирован детерминированной заглушкой LLM. "
            "Для реальной модели задайте LLM_BACKEND_MODE=openai "
            "или поднимите профиль gpu.)"
        )

    parts: list[str] = []

    for name, payload in results:
        if name == "query_metrics":
            parts.append(render_metrics(payload))
        elif name == "search_knowledge":
            parts.append(render_knowledge(payload))
        elif name == "forecast_demand":
            parts.append(render_forecast(payload))
        elif name == "propose_action":
            parts.append(render_proposal(payload))
        else:
            parts.append(
                f"Результат инструмента {name}: {json.dumps(payload, ensure_ascii=False)[:400]}"
            )

    body = "\n\n".join(p for p in parts if p)

    return (
        f"По вопросу «{question[:160]}»:\n\n{body}\n\n"
        "— — —\n"
        "Ответ сформирован детерминированной заглушкой LLM: цифры и ссылки "
        "на документы настоящие, формулировки шаблонные. Включить реальную "
        "модель: LLM_BACKEND_MODE=openai с ключом либо make up-gpu."
    )


def render_metrics(payload: Any) -> str:
    if not isinstance(payload, dict):
        return f"Метрики: {payload}"

    rows = payload.get("rows") or payload.get("data") or []
    measure = payload.get("measure", "метрика")
    if not rows:
        return (
            f"Метрика «{measure}» вернула пустой результат. Это значит, "
            "что за выбранный период данных нет, либо row-level security "
            "ограничила выборку."
        )

    lines = [f"**{measure}**, период: {payload.get('date_range', 'не указан')}"]
    for row in rows[:10]:
        if isinstance(row, dict):
            label = row.get("dimension") or row.get("label") or "итого"
            value = row.get("value")
            lines.append(f"- {label}: {value}")
        else:
            lines.append(f"- {row}")

    total = payload.get("total")
    if total is not None:
        lines.append(f"\nИтого: {total}")

    query = payload.get("cube_query")
    if query:
        lines.append(
            f"\nЗапрос к Cube, которым получена цифра: `{json.dumps(query, ensure_ascii=False)[:300]}`"
        )
    return "\n".join(lines)


def render_knowledge(payload: Any) -> str:
    if not isinstance(payload, dict):
        return f"База знаний: {payload}"

    hits = payload.get("results") or payload.get("hits") or []
    if not hits:
        return (
            "В базе знаний не найдено подходящего регламента. "
            "Это не значит, что правила нет — возможно, документ не "
            "проиндексирован: проверьте `make index-knowledge`."
        )

    lines = ["**Из регламентов:**"]
    for hit in hits[:3]:
        if not isinstance(hit, dict):
            lines.append(f"- {hit}")
            continue
        document = hit.get("document", "без названия")
        section = hit.get("section", "")
        excerpt = (hit.get("excerpt") or "").strip().replace("\n", " ")
        score = hit.get("score")
        header = f"- **{document}**"
        if section:
            header += f", раздел «{section}»"
        if score is not None:
            header += f" (релевантность {score:.2f})" if isinstance(score, (int, float)) else ""
        lines.append(header)
        if excerpt:
            lines.append(f"  > {excerpt[:400]}")
    return "\n".join(lines)


def render_forecast(payload: Any) -> str:
    if not isinstance(payload, dict):
        return f"Прогноз: {payload}"
    sku = payload.get("sku", "позиция")
    horizon = payload.get("horizon_days", "?")
    value = payload.get("forecast_units")
    if value is None:
        return f"Прогноз по {sku} недоступен: сервис прогноза не вернул значение."
    return (
        f"**Прогноз спроса**: по {sku} на {horizon} дней — {value} ед.\n"
        f"Модель: {payload.get('model_version', 'не указана')}."
    )


def render_proposal(payload: Any) -> str:
    if not isinstance(payload, dict):
        return f"Предложение: {payload}"
    return (
        f"**Создано предложение** «{payload.get('title', 'без названия')}» "
        f"(id {payload.get('proposal_id', '—')}).\n"
        "Оно ожидает вашего решения: откройте список предложений в вебе "
        "и нажмите «Одобрить» или «Отклонить». Самостоятельно я изменяющих "
        "действий не выполняю."
    )


# ---------------------------------------------------------------------------
# Токены
# ---------------------------------------------------------------------------


def count_tokens(text: str) -> int:
    """Оценка числа токенов.

    Это оценка, а не точный подсчёт: настоящий токенизатор зависит
    от модели, а задача здесь — чтобы метрики расхода в LiteLLM и спаны
    в Tempo были осмысленными, а не нулевыми. Для русского текста
    отношение примерно 1 токен на 3 символа.
    """
    return max(1, len(text) // 3)


# ---------------------------------------------------------------------------
# Эндпоинты
# ---------------------------------------------------------------------------


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "mode": "stub"}


@app.get("/v1/models")
def list_models() -> ModelsResponse:
    now = int(time.time())
    return ModelsResponse(
        data=[
            {"id": "bismar-chat-stub", "object": "model", "created": now, "owned_by": "bismar"},
            {"id": "bismar-embed-stub", "object": "model", "created": now, "owned_by": "bismar"},
        ]
    )


@app.post("/v1/chat/completions")
def chat_completions(request: ChatRequest) -> dict[str, Any]:
    if request.stream:
        # Потоковая отдача не реализована: агентный цикл её не использует,
        # а делать вид, что она есть, хуже, чем отказать явно.
        raise HTTPException(
            status_code=400,
            detail="заглушка не поддерживает stream=true; агентный цикл его не использует",
        )

    prompt_text = "\n".join(m.content or "" for m in request.messages)
    prompt_tokens = count_tokens(prompt_text)

    tool_choice = choose_tool(request)

    if tool_choice is not None:
        name, arguments = tool_choice
        # Идентификатор вызова детерминирован: один и тот же диалог
        # даёт один и тот же id, и логи сравнимы между прогонами.
        seed = hashlib.sha256(f"{name}:{prompt_text}".encode()).hexdigest()[:24]
        completion = {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": f"call_{seed}",
                    "type": "function",
                    "function": {
                        "name": name,
                        "arguments": json.dumps(arguments, ensure_ascii=False),
                    },
                }
            ],
        }
        finish_reason = "tool_calls"
        completion_tokens = count_tokens(json.dumps(arguments, ensure_ascii=False))
        LOG.info("stub: вызываю инструмент %s с аргументами %s", name, arguments)
    else:
        answer = compose_answer(request)
        completion = {"role": "assistant", "content": answer}
        finish_reason = "stop"
        completion_tokens = count_tokens(answer)
        LOG.info("stub: формирую текстовый ответ, %d токенов", completion_tokens)

    return {
        "id": f"chatcmpl-stub-{uuid.uuid5(uuid.NAMESPACE_OID, prompt_text).hex[:16]}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": request.model,
        "choices": [{"index": 0, "message": completion, "finish_reason": finish_reason}],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


@app.post("/v1/embeddings")
def embeddings(request: EmbeddingRequest) -> dict[str, Any]:
    """Эмбеддинги. Настоящие: считаются на CPU моделью multilingual-e5."""
    texts = [request.input] if isinstance(request.input, str) else request.input
    if not texts:
        raise HTTPException(status_code=400, detail="пустой input")

    model = embedder()
    # normalize_embeddings=True обязателен: Qdrant настроен на косинусную
    # метрику, а она корректна только на нормализованных векторах.
    vectors = model.encode(texts, normalize_embeddings=True, show_progress_bar=False)

    total_tokens = sum(count_tokens(t) for t in texts)
    return {
        "object": "list",
        "data": [
            {"object": "embedding", "index": i, "embedding": vector.tolist()}
            for i, vector in enumerate(vectors)
        ],
        "model": request.model,
        "usage": {"prompt_tokens": total_tokens, "total_tokens": total_tokens},
    }
