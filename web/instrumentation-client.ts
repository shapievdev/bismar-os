import * as Sentry from '@sentry/nextjs';

// Браузерный DSN задаётся отдельной переменной: он попадает в бандл,
// поэтому серверный DSN сюда передавать нельзя.
const dsn = process.env.NEXT_PUBLIC_SENTRY_DSN;

if (dsn) {
  Sentry.init({
    dsn,
    environment: process.env.NODE_ENV,
    tracesSampleRate: 0,
  });
}
