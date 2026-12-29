# Echo worker image. Build from the repository root:
#   docker build -f examples/echo-worker/Dockerfile -t ldm-echo-worker .
#
# Stage 1 builds the SDK and the example. Stage 2 has only production
# dependencies, runs as the non-root `node` user and makes outbound calls only.

FROM node:22-slim AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --ignore-scripts
COPY tsconfig.json tsup.config.ts ./
COPY schemas ./schemas
COPY src ./src
COPY examples/echo-worker ./examples/echo-worker
RUN npm run build \
 && npx tsc -p examples/echo-worker/tsconfig.json \
 && npm prune --omit=dev --ignore-scripts

FROM node:22-slim
ENV NODE_ENV=production
WORKDIR /app
# The example imports the SDK by its package name, which resolves to /app
# itself (package.json "exports" self-reference).
COPY --from=build --chown=node:node /app/package.json ./
COPY --from=build --chown=node:node /app/node_modules ./node_modules
COPY --from=build --chown=node:node /app/dist ./dist
COPY --from=build --chown=node:node /app/schemas ./schemas
COPY --from=build --chown=node:node /app/examples/echo-worker/dist ./examples/echo-worker/dist
USER node
# The SDK drains for up to 25 s on SIGTERM: give it time (docker run --stop-timeout 30).
STOPSIGNAL SIGTERM
CMD ["node", "examples/echo-worker/dist/index.js"]
