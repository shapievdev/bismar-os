import * as Sentry from '@sentry/nextjs';

/**
 * Локальный бэкенд ошибок — GlitchTip (ADR-0008). Пустой DSN означает no-op:
 * до make seed-glitchtip проекта ещё не существует, и падать из-за этого
 * веб не должен.
 */
const dsn = process.env.SENTRY_DSN;

if (dsn) {
  Sentry.init({
    dsn,
    environment: process.env.NODE_ENV,
    // Трассировка идёт в Tempo через OpenTelemetry, а не в GlitchTip:
    // у GlitchTip нет раздела performance.
    tracesSampleRate: 0,
  });
}
