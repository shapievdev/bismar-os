/**
 * Инициализация Sentry SDK. Отдельный файл на рантайм нужен потому, что
 * серверная и браузерная части инициализируются разными импортами.
 */
export async function register() {
  if (process.env.NEXT_RUNTIME === 'nodejs') {
    await import('./sentry.server.config');
  }
}

// В @sentry/nextjs 11 хук Next.js onRequestError реализуется
// функцией captureRequestError.
export { captureRequestError as onRequestError } from '@sentry/nextjs';
