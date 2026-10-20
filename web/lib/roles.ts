/**
 * Роли realm-а bismar. Должны совпадать с services/pkg/auth/auth.go
 * и с data/cube/cube.js: расхождение означало бы, что интерфейс показывает
 * кнопку, которую сервис откажется обслуживать.
 */
export const ROLE = {
  ADMIN: 'admin',
  CEO: 'ceo',
  COMMERCIAL_DIRECTOR: 'commercial_director',
  FINANCE_DIRECTOR: 'finance_director',
  LOGISTICS_DIRECTOR: 'logistics_director',
  SALES_MANAGER: 'sales_manager',
  WAREHOUSE: 'warehouse',
  ANALYST: 'analyst',
} as const;

export type Role = (typeof ROLE)[keyof typeof ROLE];

export const ROLE_TITLES: Record<string, string> = {
  [ROLE.ADMIN]: 'Администратор',
  [ROLE.CEO]: 'Генеральный директор',
  [ROLE.COMMERCIAL_DIRECTOR]: 'Коммерческий директор',
  [ROLE.FINANCE_DIRECTOR]: 'Финансовый директор',
  [ROLE.LOGISTICS_DIRECTOR]: 'Директор логистики',
  [ROLE.SALES_MANAGER]: 'Менеджер по продажам',
  [ROLE.WAREHOUSE]: 'Склад',
  [ROLE.ANALYST]: 'Аналитик',
};

export function hasRole(roles: string[] | undefined, role: Role): boolean {
  return Boolean(roles?.includes(role));
}

export function hasAnyRole(roles: string[] | undefined, wanted: Role[]): boolean {
  return Boolean(roles?.some((r) => wanted.includes(r as Role)));
}

/** Кто может одобрять крупные заказы — тот же набор, что в orders-svc. */
export function canApproveOrders(roles: string[] | undefined): boolean {
  return hasAnyRole(roles, [ROLE.COMMERCIAL_DIRECTOR, ROLE.ADMIN]);
}

/** Главная строится по роли: директору нужны другие цифры, чем менеджеру. */
export function primaryRole(roles: string[] | undefined): Role {
  const order: Role[] = [
    ROLE.ADMIN, ROLE.CEO, ROLE.COMMERCIAL_DIRECTOR, ROLE.FINANCE_DIRECTOR,
    ROLE.LOGISTICS_DIRECTOR, ROLE.ANALYST, ROLE.SALES_MANAGER, ROLE.WAREHOUSE,
  ];
  for (const role of order) {
    if (hasRole(roles, role)) return role;
  }
  return ROLE.SALES_MANAGER;
}

/**
 * Кто может решать по предложениям агента — тот же набор, что
 * в ai-directors-svc (decideRoles). Уже умышленно, чем право задать
 * вопрос: смысл человеческого контроля исчезает, если одобрить может
 * любой, кто может спросить.
 */
export function canDecideProposals(roles: string[] | undefined): boolean {
  return hasAnyRole(roles, [
    ROLE.CEO,
    ROLE.COMMERCIAL_DIRECTOR,
    ROLE.FINANCE_DIRECTOR,
    ROLE.LOGISTICS_DIRECTOR,
    ROLE.ADMIN,
  ]);
}
