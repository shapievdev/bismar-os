import { redirect } from 'next/navigation';
import { auth, signIn } from '@/auth';

/**
 * Корень: если пользователь вошёл — на сводку, иначе страница входа.
 * Вход делается серверным действием, а не ссылкой: так Auth.js сам
 * собирает PKCE-параметры.
 */
export default async function RootPage() {
  const session = await auth();
  if (session) {
    redirect('/dashboard');
  }

  return (
    <main style={{ maxWidth: 480, margin: '15vh auto', padding: 24 }}>
      <h1 style={{ fontSize: 22, marginBottom: 8 }}>BISMAR AI OS</h1>
      <p className="muted" style={{ marginBottom: 24 }}>
        Единая платформа управления торговой компанией: заказы, склад,
        аналитика и AI-директора.
      </p>
      <form
        action={async () => {
          'use server';
          await signIn('keycloak', { redirectTo: '/dashboard' });
        }}
      >
        <button className="primary" type="submit">
          Войти через Keycloak
        </button>
      </form>
      <p className="muted" style={{ marginTop: 24, fontSize: 13 }}>
        Демо-пользователи и пароли — в README, раздел «Тестовые пользователи
        Keycloak».
      </p>
    </main>
  );
}
