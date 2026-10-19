import NextAuth from 'next-auth';
import Keycloak from 'next-auth/providers/keycloak';
import type { JWT } from 'next-auth/jwt';

/**
 * Вход через Keycloak по Authorization Code + PKCE.
 *
 * Ключевая деталь: access token Keycloak кладётся в сессию и дальше
 * передаётся как Bearer и в api-gateway, и в Cube. Это тот же токен,
 * по которому Cube применяет row-level security — поэтому список заказов
 * в интерфейсе и цифры на сводке описывают одно и то же множество данных.
 *
 * Внутри сети используется KEYCLOAK_ISSUER_INTERNAL (обмен кода на токен
 * идёт с сервера), а в браузер отдаётся публичный KEYCLOAK_ISSUER: иначе
 * редирект увёл бы пользователя на недоступный ему хост.
 */
const issuer = process.env.KEYCLOAK_ISSUER!;
const internalIssuer = process.env.KEYCLOAK_ISSUER_INTERNAL ?? issuer;

interface BismarToken extends JWT {
  accessToken?: string;
  refreshToken?: string;
  expiresAt?: number;
  roles?: string[];
  managerId?: string;
  region?: string;
  error?: string;
}

/** Срок, за который токен обновляется заранее, чтобы не истечь в полёте. */
const REFRESH_MARGIN_SECONDS = 60;

async function refreshAccessToken(token: BismarToken): Promise<BismarToken> {
  try {
    const response = await fetch(`${internalIssuer}/protocol/openid-connect/token`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'refresh_token',
        client_id: process.env.KEYCLOAK_CLIENT_ID!,
        client_secret: process.env.KEYCLOAK_CLIENT_SECRET ?? '',
        refresh_token: token.refreshToken ?? '',
      }),
    });

    if (!response.ok) {
      throw new Error(`refresh failed: ${response.status} ${await response.text()}`);
    }

    const refreshed = (await response.json()) as {
      access_token: string;
      refresh_token?: string;
      expires_in: number;
    };

    return {
      ...token,
      accessToken: refreshed.access_token,
      refreshToken: refreshed.refresh_token ?? token.refreshToken,
      expiresAt: Math.floor(Date.now() / 1000) + refreshed.expires_in,
      error: undefined,
    };
  } catch (error) {
    // Не бросаем: иначе пользователь получит белый экран вместо понятного
    // предложения войти заново. Причину пишем в лог — он уходит в Loki
    // с тем же trace_id, что и запрос.
    console.error('keycloak: не удалось обновить access token', error);
    return { ...token, error: 'RefreshAccessTokenError' };
  }
}

export const { handlers, auth, signIn, signOut } = NextAuth({
  trustHost: true,
  providers: [
    Keycloak({
      clientId: process.env.KEYCLOAK_CLIENT_ID!,
      clientSecret: process.env.KEYCLOAK_CLIENT_SECRET ?? '',
      issuer,
      authorization: { params: { scope: 'openid profile email' } },
    }),
  ],
  session: { strategy: 'jwt' },
  callbacks: {
    async jwt({ token, account, profile }) {
      const t = token as BismarToken;

      if (account) {
        t.accessToken = account.access_token;
        t.refreshToken = account.refresh_token;
        t.expiresAt = account.expires_at;
      }

      if (profile) {
        // Роли и атрибуты приезжают в id token благодаря protocol mappers
        // realm-а bismar. Если их нет — realm настроен неверно, и это
        // лучше увидеть сразу, чем получить пустую сводку.
        const p = profile as Record<string, unknown>;
        const realmAccess = p.realm_access as { roles?: string[] } | undefined;
        t.roles = realmAccess?.roles ?? [];
        t.managerId = (p.manager_id as string) ?? '';
        t.region = (p.region as string) ?? '';
      }

      const now = Math.floor(Date.now() / 1000);
      if (t.expiresAt && now < t.expiresAt - REFRESH_MARGIN_SECONDS) {
        return t;
      }
      return refreshAccessToken(t);
    },

    async session({ session, token }) {
      const t = token as BismarToken;
      return {
        ...session,
        accessToken: t.accessToken,
        roles: t.roles ?? [],
        managerId: t.managerId ?? '',
        region: t.region ?? '',
        error: t.error,
      };
    },
  },
});
