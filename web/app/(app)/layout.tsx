import type { ReactNode } from 'react';
import { redirect } from 'next/navigation';
import Link from 'next/link';
import { auth, signOut } from '@/auth';
import { ROLE_TITLES, primaryRole } from '@/lib/roles';

/**
 * Защищённая область. Проверка сессии здесь, в layout-е группы маршрутов,
 * а не в каждой странице: страница, которую забыли защитить, — это не то,
 * что должно зависеть от внимательности.
 */
export default async function AppLayout({ children }: { children: ReactNode }) {
  const session = await auth();
  if (!session) {
    redirect('/');
  }

  const s = session as unknown as {
    user?: { name?: string | null; email?: string | null };
    roles?: string[];
    managerId?: string;
    region?: string;
    error?: string;
  };

  const role = primaryRole(s.roles);

  return (
    <div className="layout">
      <aside className="sidebar" style={{ display: 'flex', flexDirection: 'column' }}>
        <h1>BISMAR AI OS</h1>
        <div className="subtitle">Бисмар · локальное окружение</div>

        <nav>
          <Link href="/dashboard">Сводка</Link>
          <Link href="/orders">Заказы</Link>
          <Link href="/chat">AI-директор</Link>
          <Link href="/proposals">Предложения</Link>
        </nav>

        <div className="user-box">
          {s.error === 'RefreshAccessTokenError' && (
            <div className="badge err" style={{ marginBottom: 8 }}>
              Сессия истекла — войдите заново
            </div>
          )}
          <strong>{s.user?.name ?? s.user?.email ?? 'пользователь'}</strong>
          {ROLE_TITLES[role] ?? role}
          {s.managerId ? <div>менеджер: {s.managerId}</div> : null}
          {s.region ? <div>регион: {s.region}</div> : null}
          <form
            action={async () => {
              'use server';
              await signOut({ redirectTo: '/' });
            }}
            style={{ marginTop: 12 }}
          >
            <button type="submit">Выйти</button>
          </form>
        </div>
      </aside>

      <main className="content">{children}</main>
    </div>
  );
}
