import { auth } from '@/auth';

/**
 * Клиент api-gateway и Cube для серверных компонентов.
 *
 * ConnectRPC отдаёт JSON по тем же .proto, по которым сервисы общаются
 * по gRPC, поэтому здесь нет ни отдельного REST-слоя, ни gRPC-Web-прокси:
 * обычный fetch с JSON-телом (см. docs/adr/0006-connectrpc.md).
 */

/** Внутренний адрес: серверные компоненты ходят по докер-сети. */
const API_BASE = process.env.API_BASE_URL_INTERNAL ?? 'http://api-gateway:8010';
const CUBE_BASE = process.env.CUBE_API_URL_INTERNAL ?? 'http://cube:4000';

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

async function accessToken(): Promise<string> {
  const session = await auth();
  const token = (session as { accessToken?: string } | null)?.accessToken;
  if (!token) {
    throw new ApiError('Не авторизован: войдите через Keycloak', 401);
  }
  return token;
}

/**
 * Вызов ConnectRPC-метода. Путь — это полное имя процедуры из .proto,
 * например `/bismar.orders.v1.OrderService/ListOrders`.
 */
export async function connectRpc<TRequest, TResponse>(
  procedure: string,
  request: TRequest,
): Promise<TResponse> {
  const token = await accessToken();

  const response = await fetch(`${API_BASE}${procedure}`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Connect-Protocol-Version': '1',
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify(request ?? {}),
    // Заказы и остатки меняются постоянно; кеш здесь дал бы устаревшую
    // картинку при возврате на страницу.
    cache: 'no-store',
  });

  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as
      | { code?: string; message?: string }
      | null;
    throw new ApiError(
      body?.message ?? `Запрос ${procedure} завершился с кодом ${response.status}`,
      response.status,
      body?.code,
    );
  }

  return (await response.json()) as TResponse;
}

export interface CubeQuery {
  measures?: string[];
  dimensions?: string[];
  timeDimensions?: Array<{
    dimension: string;
    granularity?: string;
    dateRange?: string | [string, string];
  }>;
  filters?: Array<{ member: string; operator: string; values: string[] }>;
  order?: Record<string, 'asc' | 'desc'>;
  limit?: number;
}

export interface CubeResult<T = Record<string, string | number | null>> {
  data: T[];
  annotation?: unknown;
}

/**
 * Запрос к Cube с тем же токеном Keycloak.
 *
 * Cube сам проверяет подпись по JWKS realm-а и применяет row-level security
 * в queryRewrite. Поэтому фронтенд НЕ фильтрует данные по менеджеру:
 * любая попытка запросить больше, чем положено, будет урезана на стороне
 * Cube, а не на доверии к браузеру.
 */
export async function cubeQuery<T = Record<string, string | number | null>>(
  query: CubeQuery,
): Promise<CubeResult<T>> {
  const token = await accessToken();

  const url = `${CUBE_BASE}/cubejs-api/v1/load?query=${encodeURIComponent(
    JSON.stringify(query),
  )}`;

  const response = await fetch(url, {
    headers: { Authorization: token },
    cache: 'no-store',
  });

  if (!response.ok) {
    const text = await response.text().catch(() => '');
    throw new ApiError(
      `Cube вернул ${response.status}: ${text.slice(0, 200)}`,
      response.status,
    );
  }

  return (await response.json()) as CubeResult<T>;
}

/** Деньги во всей платформе — копейки. Единственное место форматирования. */
export function formatMoney(minor: number | string | null | undefined): string {
  const value = Number(minor ?? 0) / 100;
  return new Intl.NumberFormat('ru-RU', {
    style: 'currency',
    currency: 'RUB',
    maximumFractionDigits: 0,
  }).format(value);
}

export function formatNumber(value: number | string | null | undefined): string {
  return new Intl.NumberFormat('ru-RU').format(Number(value ?? 0));
}
