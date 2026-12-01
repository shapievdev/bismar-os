import type { ReactNode } from 'react';
import { redirect } from 'next/navigation';
import Link from 'next/link';
import { auth, signOut } from '@/auth';
import { AppNavigation } from '@/components/AppNavigation';
import { Icon } from '@/components/Icon';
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

  const name = s.user?.name ?? s.user?.email ?? 'Пользователь';
  const initials = name.split(' ').slice(0, 2).map(part => part[0]).join('');
  const demo = process.env.BISMAR_DEMO === 'true';

  return (
    <div className="app-shell">
      <header className="topbar">
        <Link className="brand" href="/dashboard" aria-label="BISMAR — на сводку">
          <span className="brand-mark">b.</span><span>BISMAR<span className="brand-os"> / AI OS</span></span>
        </Link>
        <AppNavigation />
        <div className="account"><span className="account-label">{ROLE_TITLES[role] ?? role}</span><span className="avatar" title={name}>{initials}</span></div>
      </header>
      <div className="workspace">
        <aside className="rail">
          <AppNavigation rail />
          <form action={async () => { 'use server'; await signOut({ redirectTo: '/' }); }}>
            <button className="icon-button" type="submit" aria-label="Выйти" title="Выйти"><Icon name="logout" /></button>
          </form>
        </aside>
        <main className="content">
          <div className="workspace-meta"><span><span className="status-dot" />{demo ? 'Демонстрационное пространство' : 'Рабочее пространство'}{s.region ? ` · ${s.region}` : ''}</span><span>{new Intl.DateTimeFormat('ru-RU', { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'Europe/Moscow' }).format(new Date())}</span></div>
          {demo && <div className="demo-notice">Демо · Искусственные данные. AI-ответы и согласования работают на локальных заглушках.</div>}
          {s.error === 'RefreshAccessTokenError' && <div className="error-box" role="alert">Сессия истекла. Выйдите и войдите заново.</div>}
          {children}
          <footer className="workspace-footer"><span>BISMAR AI OS</span><span>Данные. Решения. Действия.</span></footer>
        </main>
      </div>
    </div>
  );
}
