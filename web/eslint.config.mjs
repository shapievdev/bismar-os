import js from '@eslint/js';
import tseslint from 'typescript-eslint';
import nextPlugin from '@next/eslint-plugin-next';
import reactHooks from 'eslint-plugin-react-hooks';

// Плагины подключены напрямую, а не через eslint-config-next: тот тянет
// eslint-plugin-import, у которого peer-диапазон заканчивается на eslint 9,
// и npm начинает перекрывать peer-зависимости. Напрямую конфликтов нет,
// и ESLint остаётся последней версии (10.x).
export default tseslint.config(
  {
    // Сгенерированный из proto код и сборку не линтуем.
    ignores: ['lib/gen/**', '.next/**', 'node_modules/**', 'next-env.d.ts'],
  },
  js.configs.recommended,
  ...tseslint.configs.recommended,
  {
    plugins: {
      '@next/next': nextPlugin,
      'react-hooks': reactHooks,
    },
    rules: {
      ...nextPlugin.configs.recommended.rules,
      ...nextPlugin.configs['core-web-vitals'].rules,
      ...reactHooks.configs.recommended.rules,
      '@typescript-eslint/no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
      '@typescript-eslint/consistent-type-imports': 'error',
    },
  },
);
