-- +goose Up
-- Права на новые таблицы для роли Debezium.
-- Роль создаётся init-скриптом образа (ещё до миграций), поэтому ALTER DEFAULT
-- PRIVILEGES уже действует; этот шаг нужен для таблиц, созданных миграциями
-- в той же сессии, где default privileges могли не примениться.

-- +goose StatementBegin
DO $$
DECLARE
    dbz_role text := current_setting('bismar.debezium_user', true);
BEGIN
    IF dbz_role IS NULL OR dbz_role = '' THEN
        dbz_role := 'debezium';
    END IF;

    IF EXISTS (SELECT FROM pg_roles WHERE rolname = dbz_role) THEN
        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA public TO %I', dbz_role);
        EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', dbz_role);
    ELSE
        RAISE NOTICE 'роль % не найдена, пропускаю GRANT', dbz_role;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- Отзывать права не требуется: откат схемы удаляет сами таблицы.
SELECT 1;
