'use client';

import Link from 'next/link';
import { usePathname } from 'next/navigation';
import { Icon, type IconName } from './Icon';

const items: { href: string; title: string; icon: IconName }[] = [
  { href: '/dashboard', title: 'Сводка', icon: 'dashboard' },
  { href: '/orders', title: 'Заказы', icon: 'orders' },
  { href: '/chat', title: 'AI-директор', icon: 'chat' },
  { href: '/proposals', title: 'Предложения', icon: 'proposals' },
];
export function AppNavigation({ rail = false }: { rail?: boolean }) {
  const pathname = usePathname();
  return <nav className={rail ? 'rail-nav' : 'top-nav'} aria-label={rail ? 'Быстрая навигация' : 'Основная навигация'}>
    {items.map(item => <Link key={item.href} href={item.href} aria-current={pathname === item.href ? 'page' : undefined} title={rail ? item.title : undefined} aria-label={rail ? item.title : undefined}>
      {rail ? <Icon name={item.icon} /> : item.title}
    </Link>)}
  </nav>;
}
