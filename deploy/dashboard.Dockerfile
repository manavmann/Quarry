FROM node:24.24.0-alpine AS build
WORKDIR /build
RUN npm install --global pnpm@12.28.0
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY web/index.html web/vite.config.ts web/tsconfig.json ./
COPY web/server ./server
COPY web/src ./src
RUN pnpm build

FROM node:24.24.0-alpine
WORKDIR /app
COPY --from=build /build/dist ./dist
COPY web/server ./server
ENV HOST=0.0.0.0 PORT=8081
USER node
EXPOSE 8081
CMD ["node", "server/start.mjs"]
