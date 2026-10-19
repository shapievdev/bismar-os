import { NextResponse } from 'next/server';

/**
 * Liveness для docker HEALTHCHECK. Намеренно НЕ проверяет api-gateway:
 * веб, который не может достучаться до API, всё равно должен отдавать
 * страницу входа и понятную ошибку, а не считаться упавшим.
 */
export async function GET() {
  return NextResponse.json({ status: 'ok', service: 'web' });
}
