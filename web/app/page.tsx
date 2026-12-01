import { redirect } from 'next/navigation';
import { auth, signIn } from '@/auth';
import { Icon } from '@/components/Icon';

export default async function RootPage() {
  const session = await auth();
  if (session) redirect('/dashboard');
  const demo = process.env.BISMAR_DEMO === 'true';
  return <main className="login-page"><section className="login-story"><span className="eyebrow">BISMAR / AI OS</span><div><h1>Ваш бизнес.<br />Ясная картина.<br />Точный шаг.</h1><p style={{ marginTop: 24 }}>Заказы, склад и аналитика — в одном пространстве. AI-директора помогут увидеть главное.</p></div><span className="small-tag">ЕДИНАЯ ПЛАТФОРМА УПРАВЛЕНИЯ</span></section><section className="login-form"><div className="brand"><span className="brand-mark">b.</span><span>BISMAR<span className="brand-os"> / AI OS</span></span></div><h2>С возвращением.</h2><p>Войдите в своё рабочее пространство. Доступные данные и действия зависят от вашей роли.</p><form action={async () => { 'use server'; await signIn('keycloak', { redirectTo: '/dashboard' }); }}><button className="primary" type="submit">{demo ? 'Войти в демопространство' : 'Войти через Keycloak'}<Icon name="arrow" size={17} /></button></form><div className="login-note">{demo ? 'Демонстрационный режим с искусственными данными. Выберите роль на следующем экране — пароль не нужен.' : 'Единый вход через Keycloak. Тестовые учётные записи описаны в README проекта.'}</div></section></main>;
}
