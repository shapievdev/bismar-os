/**
 * Конфигурация Cube.
 *
 * Здесь живёт row-level security — главная причина, по которой метрики идут
 * через Cube, а не через прямой SQL из веба и Grafana. Правило «менеджер видит
 * только своих клиентов» описано ОДИН раз и применяется ко всем метрикам,
 * ко всем потребителям и ко всем будущим витринам.
 *
 * Токен — это JWT Keycloak. Cube сам проверяет подпись по JWKS realm-а
 * (CUBEJS_JWK_URL), поэтому api-gateway в этот путь не входит: веб обращается
 * к Cube напрямую с тем же токеном, с которым ходит в API.
 */

/** Роли realm-а bismar. Должны совпадать с services/pkg/auth/auth.go. */
const ROLE = {
  ADMIN: 'admin',
  CEO: 'ceo',
  COMMERCIAL_DIRECTOR: 'commercial_director',
  FINANCE_DIRECTOR: 'finance_director',
  LOGISTICS_DIRECTOR: 'logistics_director',
  SALES_MANAGER: 'sales_manager',
  WAREHOUSE: 'warehouse',
  ANALYST: 'analyst',
};

/** Роли, которые видят всё без фильтра. */
const UNRESTRICTED_ROLES = [ROLE.ADMIN, ROLE.CEO, ROLE.ANALYST];

/** Роли, ограниченные своим регионом. */
const REGION_SCOPED_ROLES = [
  ROLE.COMMERCIAL_DIRECTOR,
  ROLE.FINANCE_DIRECTOR,
  ROLE.LOGISTICS_DIRECTOR,
  ROLE.WAREHOUSE,
];

/** Кубы и представления, у которых есть измерение region. */
const REGION_AWARE = [
  'sales',
  'sales_history',
  'plan_execution',
  'stock',
  'customers',
  'revenue_overview',
];

/** Кубы и представления, у которых есть измерение manager_id. */
// sales_history НЕ входит в MANAGER_AWARE: витрина gld_sales_yoy
// агрегирована до (месяц, регион, категория) и не содержит manager_id.
// Фильтр по несуществующему измерению вернул бы ошибку Cube, а не
// пустой результат — поэтому для менеджера исторические метрики
// ограничены регионом, а не менеджером.
const MANAGER_AWARE = ['sales', 'plan_execution', 'customers', 'revenue_overview'];

const hasRole = (roles, role) => Array.isArray(roles) && roles.includes(role);
const hasAnyRole = (roles, wanted) =>
  Array.isArray(roles) && wanted.some((r) => roles.includes(r));

/**
 * Имя куба или представления, к которому относится член запроса
 * («sales.revenue» -> «sales»).
 */
const memberCube = (member) => String(member).split('.')[0];

/** Все кубы, затронутые запросом. */
const queryCubes = (query) => {
  const members = [
    ...(query.measures || []),
    ...(query.dimensions || []),
    ...(query.segments || []),
    ...(query.timeDimensions || []).map((td) => td.dimension),
  ];
  return [...new Set(members.map(memberCube))];
};

module.exports = {
  /**
   * Контекст безопасности формируется из claim-ов токена Keycloak.
   * Атрибуты manager_id и region попадают в токен protocol mapper-ами
   * realm-а (deploy/compose/conf/keycloak/realm-bismar.json).
   */
  checkAuth: async (req, auth) => {
    // Проверку подписи выполняет сам Cube по CUBEJS_JWK_URL; здесь только
    // раскладываем claim-ы в securityContext.
    const claims = auth || {};
    const roles = (claims.realm_access && claims.realm_access.roles) || [];

    req.securityContext = {
      sub: claims.sub,
      username: claims.preferred_username,
      roles,
      manager_id: claims.manager_id || '',
      region: claims.region || '',
    };
  },

  /**
   * queryRewrite дописывает фильтры в каждый запрос.
   *
   * Ключевое свойство: фильтр добавляется на уровне Cube, а не на уровне
   * клиента. Даже если кто-то обратится к Cube REST API напрямую с токеном
   * менеджера и попросит выручку по всей компании, он получит выручку
   * только своих клиентов.
   */
  queryRewrite: (query, { securityContext }) => {
    const ctx = securityContext || {};
    const roles = ctx.roles || [];

    if (hasAnyRole(roles, UNRESTRICTED_ROLES)) {
      return query;
    }

    const cubes = queryCubes(query);
    query.filters = query.filters || [];

    if (hasRole(roles, ROLE.SALES_MANAGER)) {
      // Менеджеру исторические метрики доступны в разрезе его региона:
      // см. комментарий к MANAGER_AWARE выше.
      for (const cube of cubes) {
        if (cube === 'sales_history' && ctx.region) {
          query.filters.push({
            member: 'sales_history.region',
            operator: 'equals',
            values: [ctx.region],
          });
        }
      }
      if (!ctx.manager_id) {
        // Менеджер без атрибута manager_id — ошибка настройки realm-а.
        // Пустой результат был бы хуже: расхождение списали бы на данные.
        throw new Error(
          'securityContext.manager_id пуст у пользователя с ролью sales_manager: ' +
            'проверьте protocol mapper manager_id в realm bismar',
        );
      }
      for (const cube of cubes) {
        if (MANAGER_AWARE.includes(cube)) {
          query.filters.push({
            member: `${cube}.manager_id`,
            operator: 'equals',
            values: [ctx.manager_id],
          });
        }
      }
      return query;
    }

    if (hasAnyRole(roles, REGION_SCOPED_ROLES)) {
      if (!ctx.region) {
        throw new Error(
          'securityContext.region пуст у региональной роли: ' +
            'проверьте protocol mapper region в realm bismar',
        );
      }
      for (const cube of cubes) {
        if (REGION_AWARE.includes(cube)) {
          query.filters.push({
            member: `${cube}.region`,
            operator: 'equals',
            values: [ctx.region],
          });
        }
      }
      return query;
    }

    // Неизвестная роль: ничего не показываем. Отказ по умолчанию — это то,
    // что должно происходить при появлении новой роли в realm-е, пока её
    // не описали здесь явно.
    query.filters.push({
      member: 'sales.manager_id',
      operator: 'equals',
      values: ['__no_access__'],
    });
    return query;
  },

  /**
   * Отдельный ключ кеша на каждую комбинацию ограничений: без него
   * предагрегат, посчитанный для одного менеджера, отдался бы другому.
   */
  contextToAppId: ({ securityContext }) => {
    const ctx = securityContext || {};
    if (hasAnyRole(ctx.roles || [], UNRESTRICTED_ROLES)) {
      return 'CUBE_APP_all';
    }
    return `CUBE_APP_${ctx.manager_id || 'none'}_${ctx.region || 'none'}`;
  },

  /**
   * Предагрегаты материализуются на тех же ключах, что и контекст:
   * иначе Cube Store пришлось бы пересчитывать их на каждого пользователя.
   */
  contextToOrchestratorId: ({ securityContext }) => {
    const ctx = securityContext || {};
    if (hasAnyRole(ctx.roles || [], UNRESTRICTED_ROLES)) {
      return 'CUBE_ORCH_all';
    }
    return `CUBE_ORCH_${ctx.region || 'none'}`;
  },

  /**
   * Второй источник — Trino поверх Iceberg, для исторических метрик
   * (год к году, сезонность). Подключается, когда поднят профиль lake.
   */
  driverFactory: ({ dataSource }) => {
    if (dataSource === 'trino') {
      return {
        type: 'trino',
        host: process.env.TRINO_HOST || 'trino',
        port: process.env.TRINO_PORT || '8080',
        user: process.env.TRINO_USER || 'bismar',
        catalog: 'iceberg',
        schema: 'gold',
        ssl: false,
      };
    }
    return {
      type: 'clickhouse',
      host: process.env.CUBEJS_DB_HOST,
      port: process.env.CUBEJS_DB_PORT,
      user: process.env.CUBEJS_DB_USER,
      password: process.env.CUBEJS_DB_PASS,
      database: process.env.CUBEJS_DB_NAME,
    };
  },
};
