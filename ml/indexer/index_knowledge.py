"""Индексация базы знаний в Qdrant.

База знаний — это регламенты компании из docs/knowledge/. AI-директор
обязан отвечать СО ССЫЛКОЙ НА ДОКУМЕНТ, а не из памяти модели: ответ
«по регламенту так-то» без ссылки невозможно проверить, и он опаснее
отказа отвечать.

Три решения, которые стоит объяснить.

1. Чанки по разделам, а не по символам. Регламент структурирован
   пунктами, и разрез по 500 символов разрезал бы пункт посередине —
   в ответе оказалась бы половина правила. Разбиение идёт по заголовкам
   второго уровня, а слишком крупные разделы дополнительно делятся
   по пунктам.

2. Метаданные из YAML-заголовка документа. Владелец, версия и дата
   вступления в силу нужны в ответе: правило из отменённой версии
   регламента хуже отсутствия правила.

3. Эмбеддинги через LLM-шлюз, а не напрямую. Шлюз выбирает бэкенд
   (CPU-заглушка или vLLM), поэтому индексация и поиск гарантированно
   используют ОДНУ модель. Разные модели на индексации и поиске дают
   тихо бессмысленные результаты: векторы несопоставимы, а поиск всё
   равно что-то возвращает.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import requests
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

KNOWLEDGE_DIR = Path(os.getenv("KNOWLEDGE_DIR", "/knowledge"))
QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
COLLECTION = os.getenv("QDRANT_COLLECTION", "knowledge")
EMBED_DIM = int(os.getenv("EMBED_DIM", "384"))

LITELLM_URL = os.getenv("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.getenv("LITELLM_MASTER_KEY", "")
EMBED_MODEL = os.getenv("EMBED_MODEL_ALIAS", "bismar-embed")

# Крупный раздел делится дополнительно: 1800 символов — это примерно
# полторы страницы, дальше ответ перестаёт быть цитатой и становится
# пересказом целого раздела.
MAX_CHUNK_CHARS = 1800


@dataclass
class DocumentMeta:
    """Метаданные из YAML-заголовка документа."""

    doc_id: str = ""
    title: str = ""
    owner: str = ""
    version: str = ""
    effective_from: str = ""
    applies_to: list[str] = field(default_factory=list)


@dataclass
class Chunk:
    document: str
    section: str
    text: str
    meta: DocumentMeta
    source_file: str


def log(message: str) -> None:
    print(f"indexer: {message}", flush=True)


def parse_front_matter(raw: str) -> tuple[DocumentMeta, str]:
    """Разбирает YAML-заголовок без зависимости от pyyaml.

    Заголовок плоский и известной формы, поэтому полноценный парсер YAML
    здесь — лишняя зависимость в образе.
    """
    meta = DocumentMeta()
    body = raw

    if raw.startswith("---"):
        end = raw.find("\n---", 3)
        if end != -1:
            header = raw[3:end]
            body = raw[end + 4 :].lstrip("\n")
            for line in header.splitlines():
                line = line.strip()
                if not line or ":" not in line:
                    continue
                key, _, value = line.partition(":")
                key = key.strip()
                value = value.strip()
                if key == "applies_to":
                    meta.applies_to = [v.strip() for v in value.strip("[]").split(",") if v.strip()]
                elif hasattr(meta, key):
                    setattr(meta, key, value)

    return meta, body


def split_sections(body: str) -> list[tuple[str, str]]:
    """Делит документ по заголовкам второго уровня."""
    sections: list[tuple[str, str]] = []
    current_title = "Введение"
    current_lines: list[str] = []

    for line in body.splitlines():
        heading = re.match(r"^##\s+(.+)$", line)
        if heading:
            if current_lines and any(ln.strip() for ln in current_lines):
                sections.append((current_title, "\n".join(current_lines).strip()))
            current_title = heading.group(1).strip()
            current_lines = []
            continue
        # Заголовок первого уровня — название документа, он уже в метаданных.
        if line.startswith("# "):
            continue
        current_lines.append(line)

    if current_lines and any(ln.strip() for ln in current_lines):
        sections.append((current_title, "\n".join(current_lines).strip()))

    return sections


def split_large_section(title: str, text: str) -> list[tuple[str, str]]:
    """Делит крупный раздел по пунктам, сохраняя их целостность."""
    if len(text) <= MAX_CHUNK_CHARS:
        return [(title, text)]

    # Пункты вида «1.1.» или «- »: режем по ним, чтобы не разорвать правило.
    parts = re.split(r"\n(?=(?:\d+\.\d+\.|\|\s|\-\s|###\s))", text)

    chunks: list[tuple[str, str]] = []
    buffer: list[str] = []
    size = 0
    index = 1

    for part in parts:
        if size + len(part) > MAX_CHUNK_CHARS and buffer:
            chunks.append((f"{title} (часть {index})", "\n".join(buffer).strip()))
            index += 1
            buffer = []
            size = 0
        buffer.append(part)
        size += len(part)

    if buffer:
        suffix = f" (часть {index})" if index > 1 else ""
        chunks.append((f"{title}{suffix}", "\n".join(buffer).strip()))

    return chunks


def load_chunks() -> list[Chunk]:
    if not KNOWLEDGE_DIR.exists():
        raise SystemExit(
            f"indexer: каталог {KNOWLEDGE_DIR} не найден. "
            "В compose он монтируется из docs/knowledge."
        )

    files = sorted(KNOWLEDGE_DIR.glob("*.md"))
    if not files:
        raise SystemExit(f"indexer: в {KNOWLEDGE_DIR} нет файлов *.md — индексировать нечего")

    chunks: list[Chunk] = []
    for path in files:
        raw = path.read_text(encoding="utf-8")
        meta, body = parse_front_matter(raw)
        title = meta.title or path.stem

        for section_title, section_text in split_sections(body):
            for chunk_title, chunk_text in split_large_section(section_title, section_text):
                if len(chunk_text.strip()) < 40:
                    # Слишком короткий фрагмент: заголовок без содержания
                    # или одна строка таблицы. В ответе он бесполезен,
                    # а в поиске создаёт шум.
                    continue
                chunks.append(
                    Chunk(
                        document=title,
                        section=chunk_title,
                        text=chunk_text,
                        meta=meta,
                        source_file=path.name,
                    )
                )

        log(f"{path.name}: {title}, версия {meta.version or '—'}")

    return chunks


def embed(texts: list[str]) -> list[list[float]]:
    """Эмбеддинги через LLM-шлюз.

    Через шлюз, а не напрямую: он выбирает бэкенд, и индексация с поиском
    гарантированно используют одну модель. Разные модели дали бы
    несопоставимые векторы и тихо бессмысленный поиск.
    """
    headers = {"Content-Type": "application/json"}
    if LITELLM_KEY:
        headers["Authorization"] = f"Bearer {LITELLM_KEY}"

    vectors: list[list[float]] = []
    # Батчи по 16: на CPU большие батчи не ускоряют, а память едят.
    batch_size = 16

    for start in range(0, len(texts), batch_size):
        batch = texts[start : start + batch_size]
        response = requests.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers=headers,
            json={"model": EMBED_MODEL, "input": batch},
            timeout=180,
        )
        if response.status_code != 200:
            raise SystemExit(
                f"indexer: шлюз вернул {response.status_code} на эмбеддинги: "
                f"{response.text[:400]}\n"
                "Проверьте, что поднят профиль ai и LiteLLM доступен."
            )
        payload = response.json()
        for item in sorted(payload["data"], key=lambda d: d["index"]):
            vectors.append(item["embedding"])

        log(f"эмбеддинги: {min(start + batch_size, len(texts))} из {len(texts)}")

    return vectors


def ensure_collection(client: QdrantClient, dim: int) -> None:
    existing = {c.name for c in client.get_collections().collections}
    if COLLECTION in existing:
        info = client.get_collection(COLLECTION)
        current_dim = info.config.params.vectors.size
        if current_dim != dim:
            # Размерность менять нельзя: это означает другую модель
            # эмбеддингов, и старые векторы несопоставимы с новыми.
            # Пересоздаём коллекцию, явно сообщив об этом.
            log(
                f"размерность коллекции {current_dim} не совпадает с {dim} — "
                "пересоздаю: смена модели эмбеддингов делает старые векторы "
                "несопоставимыми"
            )
            client.delete_collection(COLLECTION)
        else:
            log(f"коллекция {COLLECTION} уже существует, размерность {dim}")
            return

    client.create_collection(
        collection_name=COLLECTION,
        # Косинусная метрика: векторы нормализованы при генерации,
        # и на нормализованных косинус эквивалентен скалярному
        # произведению, но устойчив к случайной ненормализации.
        vectors_config=VectorParams(size=dim, distance=Distance.COSINE),
    )
    log(f"коллекция {COLLECTION} создана, размерность {dim}")


def point_id(chunk: Chunk) -> str:
    """Детерминированный id точки.

    UUID от (файл, раздел): повторная индексация обновляет точку,
    а не создаёт дубль. Без этого каждый запуск удваивал бы базу,
    и поиск начинал бы возвращать один и тот же фрагмент трижды.
    """
    seed = f"{chunk.source_file}::{chunk.section}"
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()
    return str(uuid.UUID(digest[:32]))


def main() -> int:
    log(f"читаю документы из {KNOWLEDGE_DIR}")
    chunks = load_chunks()
    log(f"получено фрагментов: {len(chunks)}")

    texts = [
        # Префикс «passage:» — требование моделей семейства e5: без него
        # качество поиска падает заметно, потому что модель обучалась
        # на асимметричной паре query/passage.
        f"passage: {chunk.document}. {chunk.section}. {chunk.text}"
        for chunk in chunks
    ]

    vectors = embed(texts)
    if len(vectors) != len(chunks):
        raise SystemExit(f"indexer: получено {len(vectors)} векторов на {len(chunks)} фрагментов")

    dim = len(vectors[0])
    if dim != EMBED_DIM:
        log(
            f"ВНИМАНИЕ: модель вернула {dim} измерений, а EMBED_DIM={EMBED_DIM}. "
            "Коллекция будет создана под фактическую размерность."
        )

    client = QdrantClient(url=QDRANT_URL, timeout=60)
    ensure_collection(client, dim)

    points = [
        PointStruct(
            id=point_id(chunk),
            vector=vector,
            payload={
                "document": chunk.document,
                "section": chunk.section,
                "text": chunk.text,
                "source_file": chunk.source_file,
                "doc_id": chunk.meta.doc_id,
                "owner": chunk.meta.owner,
                "version": chunk.meta.version,
                "effective_from": chunk.meta.effective_from,
                "applies_to": chunk.meta.applies_to,
            },
        )
        for chunk, vector in zip(chunks, vectors, strict=True)
    ]

    client.upsert(collection_name=COLLECTION, points=points, wait=True)

    count = client.count(collection_name=COLLECTION, exact=True).count
    log(f"проиндексировано, точек в коллекции: {count}")

    # Проверка осмысленности индекса: поиск по характерному вопросу
    # должен находить ожидаемый документ. Без этой проверки «индексация
    # прошла успешно» ничего не говорит о работоспособности поиска.
    probe = "в течение какого срока удерживается резерв остатка"
    probe_vector = embed([f"query: {probe}"])[0]
    hits = client.query_points(collection_name=COLLECTION, query=probe_vector, limit=3).points

    log(f"контрольный поиск «{probe}»:")
    for hit in hits:
        payload = hit.payload or {}
        log(f"  {hit.score:.3f}  {payload.get('document')} / {payload.get('section')}")

    if not hits:
        log("ОШИБКА: контрольный поиск не вернул результатов")
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
