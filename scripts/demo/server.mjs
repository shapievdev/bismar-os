// Local demo only: synthetic data, mock OIDC, no real business actions.
import http from 'node:http';
import { generateKeyPairSync, sign, randomUUID, createHash } from 'node:crypto';
const issuer = process.env.KEYCLOAK_ISSUER ?? 'http://localhost:8088/realms/bismar';
const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
const jwk = { ...publicKey.export({ format: 'jwk' }), kid: 'local-preview', use: 'sig', alg: 'RS256' };
const codes = new Map();
const users = { ceo: ['Генеральный директор', 'ceo'], comdir: ['Коммерческий директор', 'commercial_director'], findir: ['Финансовый директор', 'finance_director'], logdir: ['Директор логистики', 'logistics_director'], manager1: ['Менеджер продаж', 'sales_manager'], analyst1: ['Аналитик', 'analyst'] };
const json = (res, data, status = 200) => { res.writeHead(status, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(data)); };
const jwt = (claims) => { const a = Buffer.from(JSON.stringify({ alg: 'RS256', kid: jwk.kid })).toString('base64url'); const b = Buffer.from(JSON.stringify(claims)).toString('base64url'); return `${a}.${b}.${sign('RSA-SHA256', Buffer.from(`${a}.${b}`), privateKey).toString('base64url')}`; };
const profile = (user) => ({ iss: issuer, sub: user, aud: 'web', iat: Math.floor(Date.now() / 1000), exp: Math.floor(Date.now() / 1000) + 3600, name: users[user][0], preferred_username: user, email: `${user}@demo.local`, email_verified: true, realm_access: { roles: [users[user][1]] }, manager_id: user === 'manager1' ? 'MGR-001' : '', region: 'Москва' });
const orders = Array.from({ length: 24 }, (_, i) => ({ orderId: `DEMO-${1001 + i}`, customerId: `Клиент ${i + 1}`, managerId: i % 2 ? 'MGR-002' : 'MGR-001', region: 'Москва', warehouseId: 'WH-001', status: i < 3 ? 'ORDER_STATUS_AWAITING_APPROVAL' : i % 3 ? 'ORDER_STATUS_SHIPPED' : 'ORDER_STATUS_CONFIRMED', total: { amountMinor: String((150000 + i * 23500) * 100), currencyCode: 'RUB' }, workflowId: `demo-order-${i}`, createdAt: new Date().toISOString() }));
const proposals = [];
const read = async (req) => { let b = ''; for await (const c of req)
    b += c; return b; };
const handler = async (req, res) => {
    try {
        const u = new URL(req.url, 'http://localhost');
        if (u.pathname.endsWith('/.well-known/openid-configuration'))
            return json(res, { issuer, authorization_endpoint: `${issuer}/protocol/openid-connect/auth`, token_endpoint: `${issuer}/protocol/openid-connect/token`, userinfo_endpoint: `${issuer}/protocol/openid-connect/userinfo`, jwks_uri: `${issuer}/protocol/openid-connect/certs`, response_types_supported: ['code'], subject_types_supported: ['public'], id_token_signing_alg_values_supported: ['RS256'], token_endpoint_auth_methods_supported: ['client_secret_post', 'client_secret_basic', 'none'], code_challenge_methods_supported: ['S256'] });
        if (u.pathname.endsWith('/certs'))
            return json(res, { keys: [jwk] });
        if (u.pathname.endsWith('/auth')) {
            const user = u.searchParams.get('demo_user');
            if (!users[user]) {
                res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
                return res.end(`<html lang="ru"><title>BISMAR — демо-вход</title><body style="font:18px system-ui;max-width:680px;margin:70px auto;background:#101827;color:#eef"><h1>BISMAR AI OS</h1><p>Демонстрационный режим. Данные искусственные, серверные сервисы заменены локальными заглушками.</p><h2>Выберите роль</h2>${Object.entries(users).map(([k, v]) => { const q = new URLSearchParams(u.searchParams); q.set('demo_user', k); return `<p><a style="color:#83c5ff" href="?${q.toString().replaceAll('&', '&amp;')}">${v[0]}</a></p>`; }).join('')}</body></html>`);
            }
            const code = randomUUID();
            codes.set(code, { user, params: u.searchParams });
            const target = new URL(u.searchParams.get('redirect_uri'));
            target.searchParams.set('code', code);
            if (u.searchParams.has('state'))
                target.searchParams.set('state', u.searchParams.get('state'));
            res.writeHead(302, { Location: target.href });
            return res.end();
        }
        if (u.pathname.endsWith('/token')) {
            const p = new URLSearchParams(await read(req));
            let user, nonce;
            if (p.get('grant_type') === 'refresh_token')
                user = p.get('refresh_token');
            else {
                const entry = codes.get(p.get('code'));
                if (!entry)
                    return json(res, { error: 'invalid_grant' }, 400);
                codes.delete(p.get('code'));
                user = entry.user;
                nonce = entry.params.get('nonce');
                const challenge = entry.params.get('code_challenge');
                if (challenge && createHash('sha256').update(p.get('code_verifier') || '').digest('base64url') !== challenge)
                    return json(res, { error: 'invalid_grant' }, 400);
            }
            if (!users[user])
                return json(res, { error: 'invalid_grant' }, 400);
            const claims = profile(user);
            if (nonce)
                claims.nonce = nonce;
            return json(res, { access_token: jwt(claims), id_token: jwt(claims), token_type: 'Bearer', expires_in: 3600, refresh_token: user, scope: 'openid profile email' });
        }
        let claims = {};
        try {
            claims = JSON.parse(Buffer.from((req.headers.authorization || '').replace(/^Bearer /, '').split('.')[1], 'base64url'));
        }
        catch { }
        if (u.pathname.endsWith('/userinfo'))
            return json(res, profile(claims.sub || 'ceo'));
        if (u.pathname.includes('/cubejs-api/')) {
            const q = JSON.parse(u.searchParams.get('query') || '{}');
            const revenue = claims.sub === 'manager1' ? 9062004 : 20072825;
            let data;
            if (q.dimensions?.includes('sales.category'))
                data = ['Электроинструмент', 'Крепёж', 'Сантехника', 'Расходные материалы'].map((category, i) => ({ 'sales.category': category, 'sales.revenue': revenue * [.4, .3, .2, .1][i], 'sales.margin_percent': 22 + i }));
            else {
                const values = { 'sales.revenue': revenue, 'sales.margin': revenue * .24, 'sales.margin_percent': 24, 'sales.orders_count': 248, 'sales.average_order_value': revenue / 248, 'plan_execution.plan': 25000000, 'plan_execution.fact': revenue, 'plan_execution.execution_percent': revenue / 250000, 'stock.stock_value': 17500000, 'stock.sku_count': 1000 };
                data = [Object.fromEntries((q.measures || []).map(m => [m, values[m] ?? 0]))];
            }
            return json(res, { data });
        }
        const body = req.method === 'POST' ? JSON.parse(await read(req) || '{}') : {};
        if (u.pathname.endsWith('/ListOrders'))
            return json(res, { orders: claims.sub === 'manager1' ? orders.filter(o => o.managerId === 'MGR-001') : orders, pageInfo: { hasMore: false } });
        if (u.pathname.endsWith('/ApproveOrder')) {
            const o = orders.find(o => o.orderId === body.orderId);
            if (o)
                o.status = body.approved ? 'ORDER_STATUS_CONFIRMED' : 'ORDER_STATUS_CANCELLED';
            return json(res, { signalSent: true });
        }
        if (u.pathname.endsWith('/ListProposals'))
            return json(res, { proposals: body.status && body.status !== 'PROPOSAL_STATUS_UNSPECIFIED' ? proposals.filter(p => p.status === body.status) : proposals });
        if (u.pathname.endsWith('/DecideProposal')) {
            const p = proposals.find(p => p.proposalId === body.proposalId);
            if (p)
                p.status = body.approved ? 'PROPOSAL_STATUS_EXECUTED' : 'PROPOSAL_STATUS_REJECTED';
            return json(res, { signalSent: true });
        }
        if (u.pathname.endsWith('/Ask')) {
            let answer = 'Демонстрационный ответ: выручка за 30 дней — 20 072 825 ₽, маржинальность — 24 %. Эти данные искусственные; реальная языковая модель не подключена.';
            if (/предлож|пополни/i.test(body.question || '')) {
                proposals.push({ proposalId: randomUUID(), director: body.director, actionType: 'replenish_stock', title: 'Демо: пополнить запас', rationale: 'Тестовое предложение для просмотра процесса согласования. Реальные действия не выполняются.', payloadJson: JSON.stringify({ sku: 'SKU-001', quantity: 100 }), status: 'PROPOSAL_STATUS_AWAITING_APPROVAL', workflowId: 'demo-in-memory', createdAt: new Date().toISOString() });
                answer = 'Создано тестовое предложение о пополнении запаса. Посмотрите раздел «Предложения». Реальное действие не выполнялось.';
            }
            return json(res, { conversationId: body.conversationId || randomUUID(), answer, metrics: [], knowledge: [], model: 'local-demo-stub', inputTokens: '0', outputTokens: '0' });
        }
        return json(res, { status: 'demo', message: 'Local preview only' });
    }
    catch (error) {
        console.error(error);
        json(res, { error: 'demo_error' }, 500);
    }
};
for (const port of [Number(process.env.BISMAR_DEMO_AUTH_PORT ?? 8088), Number(process.env.BISMAR_DEMO_CUBE_PORT ?? 4000), Number(process.env.BISMAR_DEMO_API_PORT ?? 8010)]) {
    const server = http.createServer(handler);
    server.on('error', (error) => { console.error(error.message); process.exit(1); });
    server.listen(port, '127.0.0.1', () => console.log(`Demo service: http://localhost:${port}`));
}
