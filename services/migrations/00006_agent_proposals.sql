-- +goose Up
-- Предложения ИИ-директоров и журнал одобренных действий.
--
-- Обе таблицы — локальные таблицы координатора Citus, не распределённые.
-- Причина та же, что у outbox (docs/adr/0012-citus-cdc-outbox.md): их читает
-- Debezium через логическую репликацию, а логический декодер видит только
-- WAL координатора. Распредели их по воркерам — и CDC перестанет их замечать.
-- Объём здесь ничтожный: предложение создаётся человеком через агента,
-- а не трафиком.

CREATE TABLE agent_proposals (
    proposal_id text        PRIMARY KEY,
    director    text        NOT NULL
        CHECK (director IN ('DIRECTOR_KIND_COMMERCIAL',
                            'DIRECTOR_KIND_FINANCE',
                            'DIRECTOR_KIND_LOGISTICS')),
    action_type text        NOT NULL,
    title       text        NOT NULL,
    rationale   text        NOT NULL DEFAULT '',
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    -- Значения совпадают с enum bismar.ai.v1.ProposalStatus без префикса
    -- PROPOSAL_STATUS_. Соответствие проверяется при старте сервиса
    -- (assertStatusMapping), чтобы рассинхронизация не доехала до рантайма.
    status      text        NOT NULL DEFAULT 'AWAITING_APPROVAL'
        CHECK (status IN ('AWAITING_APPROVAL', 'APPROVED', 'REJECTED',
                          'EXECUTED', 'FAILED')),
    -- NULL означает, что workflow одобрения не запустился: предложение видно
    -- человеку, но автоматическое выполнение после одобрения не произойдёт.
    workflow_id text        UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    decided_at  timestamptz,
    decided_by  text,
    comment     text,

    -- Решение без автора — это предложение, по которому нельзя спросить
    -- «кто одобрил». Human-in-the-loop без подписи человека бессмыслен.
    CONSTRAINT agent_proposals_decision_has_author CHECK (
        (status = 'AWAITING_APPROVAL' AND decided_at IS NULL AND decided_by IS NULL)
        OR (status <> 'AWAITING_APPROVAL' AND decided_at IS NOT NULL AND decided_by IS NOT NULL)
    )
);

-- Основной запрос интерфейса: «что ждёт моего решения».
CREATE INDEX agent_proposals_pending_idx
    ON agent_proposals (director, created_at DESC)
    WHERE status = 'AWAITING_APPROVAL';

CREATE INDEX agent_proposals_created_idx ON agent_proposals (created_at DESC);

-- Журнал выполненных действий.
--
-- Пишется активностью Temporal ПОСЛЕ одобрения человеком — это и есть
-- единственный след того, что действие состоялось. Запись попадает в CDC,
-- поэтому путь «одобрение → Kafka → Iceberg» виден целиком, а Flink
-- подхватывает новый топик по шаблону подписки без перезапуска джобы.
CREATE TABLE agent_action_log (
    action_id   bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    proposal_id text        NOT NULL REFERENCES agent_proposals (proposal_id),
    director    text        NOT NULL,
    action_type text        NOT NULL,
    payload     jsonb       NOT NULL DEFAULT '{}'::jsonb,
    approved_by text        NOT NULL,
    executed_at timestamptz NOT NULL DEFAULT now(),
    -- Пустая строка — успех. Текст — причина отказа.
    failure     text        NOT NULL DEFAULT ''
);

CREATE INDEX agent_action_log_proposal_idx ON agent_action_log (proposal_id);
CREATE INDEX agent_action_log_executed_idx ON agent_action_log (executed_at DESC);

-- Утренние сводки директоров.
--
-- Одна строка на директора в сутки: повторный прогон расписания
-- перезаписывает её. Храним вместе с метриками и токенами — иначе
-- нельзя ответить ни «откуда цифра в сводке», ни «сколько она стоила».
CREATE TABLE agent_daily_summary (
    summary_date  date        NOT NULL,
    director      text        NOT NULL
        CHECK (director IN ('DIRECTOR_KIND_COMMERCIAL',
                            'DIRECTOR_KIND_FINANCE',
                            'DIRECTOR_KIND_LOGISTICS')),
    summary       text        NOT NULL,
    metrics       jsonb       NOT NULL DEFAULT '[]'::jsonb,
    input_tokens  bigint      NOT NULL DEFAULT 0,
    output_tokens bigint      NOT NULL DEFAULT 0,
    model         text        NOT NULL DEFAULT '',
    generated_at  timestamptz NOT NULL DEFAULT now(),

    PRIMARY KEY (summary_date, director)
);

ALTER TABLE agent_proposals  REPLICA IDENTITY FULL;
ALTER TABLE agent_action_log REPLICA IDENTITY FULL;

-- Добавляем журнал в CDC-публикацию.
--
-- Именно так проверяется требование «новый CDC-топик появляется в Iceberg
-- без перезапуска джобы»: таблица добавлена здесь, Debezium создаёт топик
-- cdc.public.agent_action_log, а CdcToIcebergJob подписан на шаблон
-- cdc\.public\..* и пишет его в ту же bronze-таблицу с другим source_topic.
ALTER PUBLICATION bismar_cdc_pub ADD TABLE agent_action_log;

-- +goose StatementBegin
DO $$
DECLARE
    dbz_role text := coalesce(nullif(current_setting('bismar.debezium_user', true), ''), 'debezium');
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = dbz_role) THEN
        EXECUTE format(
            'GRANT SELECT ON agent_proposals, agent_action_log, agent_daily_summary TO %I',
            dbz_role);
    ELSE
        RAISE NOTICE 'роль % не найдена, пропускаю GRANT', dbz_role;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
ALTER PUBLICATION bismar_cdc_pub DROP TABLE agent_action_log;
DROP TABLE IF EXISTS agent_daily_summary;
DROP TABLE IF EXISTS agent_action_log;
DROP TABLE IF EXISTS agent_proposals;
