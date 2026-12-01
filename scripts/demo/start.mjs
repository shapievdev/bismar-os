import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { access, cp, mkdir, readFile, writeFile } from 'node:fs/promises';
import net from 'node:net';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const root = fileURLToPath(new URL('../../', import.meta.url));
const web = path.join(root, 'web');
const children = new Set();
let stopping = false;

function terminate(child, signal) {
  try { process.kill(process.platform === 'win32' ? child.pid : -child.pid, signal); }
  catch (error) { if (error.code !== 'ESRCH') console.error(error.message); }
}

async function stop(code = 0) {
  if (stopping) return;
  stopping = true;
  const running = [...children];
  for (const child of running) terminate(child, 'SIGTERM');
  const timer = setTimeout(() => {
    for (const child of running) terminate(child, 'SIGKILL');
  }, 5000);
  await Promise.all(running.map(child => new Promise(resolve => {
    if (child.exitCode !== null || child.signalCode !== null) resolve();
    else child.once('exit', resolve);
  })));
  clearTimeout(timer);
  process.exitCode = code;
}

process.on('SIGINT', () => void stop());
process.on('SIGTERM', () => void stop());

function start(command, args, env, cwd = web) {
  if (stopping) throw new Error('Запуск остановлен.');
  const child = spawn(command, args, {
    cwd, env, stdio: 'inherit', detached: process.platform !== 'win32',
  });
  children.add(child);
  child.once('exit', () => children.delete(child));
  return child;
}

function run(command, args, env) {
  const child = start(command, args, env);
  return new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('exit', code => code === 0 ? resolve() : reject(new Error(`${command}: код ${code}`)));
  });
}

const selectedPorts = new Set();
async function freePort(preferred) {
  for (let port = preferred; port < 65536; port++) {
    if (selectedPorts.has(port)) continue;
    const occupied = await Promise.all(['127.0.0.1', '::1'].map(host => new Promise(resolve => {
      const socket = net.connect({ host, port });
      const finish = value => { socket.destroy(); resolve(value); };
      socket.once('connect', () => finish(true));
      socket.once('error', () => finish(false));
      socket.setTimeout(500, () => finish(true));
    })));
    if (occupied.some(Boolean)) continue;
    const results = await Promise.all(['127.0.0.1', '::1'].map(host => new Promise((resolve, reject) => {
      const server = net.createServer();
      server.once('error', error => {
        if (error.code === 'EADDRINUSE') resolve(false);
        else if (host === '::1' && ['EAFNOSUPPORT', 'EADDRNOTAVAIL'].includes(error.code)) resolve(true);
        else reject(error);
      });
      server.listen(port, host, () => server.close(() => resolve(true)));
    })));
    const available = results.every(Boolean);
    if (available) { selectedPorts.add(port); return port; }
  }
  throw new Error('Не найден свободный порт.');
}

async function ready(url) {
  for (let attempt = 0; attempt < 60; attempt++) {
    if (stopping) throw new Error('Сервис остановился до завершения запуска.');
    try {
      const response = await fetch(url, { signal: AbortSignal.timeout(1000) });
      if (response.ok) return;
    } catch { /* Retry until the readiness deadline. */ }
    await new Promise(resolve => setTimeout(resolve, 500));
  }
  throw new Error(`Сервис не готов: ${url}`);
}

try {
  if (Number(process.versions.node.split('.')[0]) < 22) throw new Error('Нужен Node.js 22 или новее.');
  const webPort = await freePort(3000);
  const authPort = await freePort(8088);
  const cubePort = await freePort(4000);
  const apiPort = await freePort(8010);
  const webUrl = `http://localhost:${webPort}`;
  const issuer = `http://localhost:${authPort}/realms/bismar`;
  const cache = path.join(root, '.cache', 'demo');
  await mkdir(cache, { recursive: true });
  let node = process.execPath;
  const [major, minor] = process.versions.node.split('.').map(Number);
  if (major === 23 || (major === 22 && minor < 13)) {
    const runtime = path.join(cache, 'runtime');
    node = path.join(runtime, 'node_modules', 'node', 'bin', 'node');
    try { await access(node); }
    catch {
      console.log('Установка Node.js 24.13.0 в локальный кэш проекта…');
      await run('npm', ['install', '--prefix', runtime, '--no-save', '--package-lock=false',
        '--no-audit', '--no-fund', 'node@24.13.0'], process.env);
    }
  }
  const secretPath = path.join(cache, 'auth-secret');
  try {
    await writeFile(secretPath, randomBytes(32).toString('base64url'), { flag: 'wx', mode: 0o600 });
  } catch (error) { if (error.code !== 'EEXIST') throw error; }
  // Explicit overrides keep the demo separate from Docker and local real-service settings.
  const env = {
    ...process.env,
    PATH: `${path.dirname(node)}${path.delimiter}${process.env.PATH ?? ''}`,
    AUTH_SECRET: (await readFile(secretPath, 'utf8')).trim(),
    AUTH_URL: webUrl,
    AUTH_TRUST_HOST: 'true',
    BISMAR_DEMO: 'true',
    KEYCLOAK_ISSUER: issuer,
    KEYCLOAK_ISSUER_INTERNAL: issuer,
    BISMAR_DEMO_AUTH_PORT: String(authPort),
    BISMAR_DEMO_CUBE_PORT: String(cubePort),
    BISMAR_DEMO_API_PORT: String(apiPort),
    KEYCLOAK_CLIENT_ID: 'web',
    KEYCLOAK_CLIENT_SECRET: '',
    API_BASE_URL_INTERNAL: `http://localhost:${apiPort}`,
    CUBE_API_URL_INTERNAL: `http://localhost:${cubePort}`,
    NEXT_TELEMETRY_DISABLED: '1',
    SENTRY_DSN: '',
    NEXT_PUBLIC_SENTRY_DSN: '',
    HOSTNAME: '127.0.0.1',
    PORT: String(webPort),
  };
  console.log('BISMAR: деморежим с искусственными данными. Docker и настоящая AI-модель не используются.');
  console.log('Проверка зависимостей и сборка интерфейса…');
  if (process.env.BISMAR_SKIP_INSTALL !== '1') await run('npm', ['ci', '--include=dev', '--no-audit', '--no-fund'], env);
  await run('npm', ['run', 'build'], env);
  const standalone = path.join(web, '.next', 'standalone');
  await cp(path.join(web, '.next', 'static'), path.join(standalone, '.next', 'static'), { recursive: true });
  await cp(path.join(web, 'public'), path.join(standalone, 'public'), { recursive: true });
  for (const file of [path.join(root, 'scripts', 'demo', 'server.mjs'), path.join(standalone, 'server.js')]) {
    const child = start(node, [file], { ...env, NODE_ENV: 'production' });
    child.once('error', error => { console.error(error.message); void stop(1); });
    child.once('exit', code => {
      if (!stopping) { console.error(`Сервис завершился (код ${code}).`); void stop(1); }
    });
  }
  await Promise.all([
    ready(`${webUrl}/api/health`),
    ready(`${issuer}/.well-known/openid-configuration`),
    ready(`http://localhost:${cubePort}/`), ready(`http://localhost:${apiPort}/`),
  ]);
  if (!stopping) console.log(`\nГотово: ${webUrl}\nНажмите «Войти через Keycloak» и выберите роль.\nОстановка: Ctrl+C. Демо-изменения хранятся в памяти до остановки.\n`);
} catch (error) {
  if (!stopping) console.error(`Ошибка запуска: ${error.message}`);
  await stop(stopping ? 0 : 1);
}
