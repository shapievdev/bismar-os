import type { NextConfig } from 'next';
import { withSentryConfig } from '@sentry/nextjs';

const nextConfig: NextConfig = {
  // Standalone-сборка нужна для минимального рантайм-образа (см.
  // deploy/compose/images/web/Dockerfile).
  output: 'standalone',
  reactStrictMode: true,
  experimental: {
    // Серверные компоненты обращаются к api-gateway по внутреннему адресу.
    serverActions: { bodySizeLimit: '1mb' },
  },
  // Трейс из браузера должен склеиваться с трейсом сервисов, поэтому
  // instrumentation-hook включён (instrumentation.ts).
  env: {
    NEXT_PUBLIC_API_BASE_URL: process.env.NEXT_PUBLIC_API_BASE_URL ?? 'http://localhost:8010',
  },
};

export default withSentryConfig(nextConfig, {
  silent: true,
  // GlitchTip не поддерживает загрузку source maps — отключаем явно,
  // чтобы сборка не падала на попытке их отправить.
  sourcemaps: { disable: true },
  disableLogger: true,
});
