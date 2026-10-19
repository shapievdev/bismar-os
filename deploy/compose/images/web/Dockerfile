# syntax=docker/dockerfile:1.19
ARG NODE_VERSION=24.22.0-alpine
FROM node:${NODE_VERSION} AS deps

WORKDIR /app
COPY web/package.json web/package-lock.json* web/.npmrc ./
RUN --mount=type=cache,target=/root/.npm \
    if [ -f package-lock.json ]; then npm ci --no-audit --no-fund; \
    else npm install --no-audit --no-fund; fi

FROM node:${NODE_VERSION} AS build

WORKDIR /app
COPY --from=deps /app/node_modules ./node_modules
COPY web/ ./
# Сгенерированный из proto TypeScript лежит в web/lib/gen (make generate).
ENV NEXT_TELEMETRY_DISABLED=1
RUN npm run build

# output: 'standalone' в next.config.ts даёт минимальный рантайм.
FROM node:${NODE_VERSION} AS runtime

WORKDIR /app
ENV NODE_ENV=production NEXT_TELEMETRY_DISABLED=1 PORT=3000 HOSTNAME=0.0.0.0

COPY --from=build /app/public ./public
COPY --from=build /app/.next/standalone ./
COPY --from=build /app/.next/static ./.next/static

USER node
EXPOSE 3000
CMD ["node", "server.js"]
