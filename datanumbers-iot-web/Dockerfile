# --- build ---
FROM node:22-alpine AS builder
WORKDIR /app

# Cache layer de deps
COPY package.json package-lock.json* ./
RUN --mount=type=cache,target=/root/.npm \
    npm install --no-audit --no-fund

# URLs do gateway resolvidas em build time. Default vazio = mesma origem do
# bundle (axios usa caminho relativo → o nginx do container web encaminha
# /api/* pro gateway). Em prod, sobrescreva pra apontar pra outro host
# (ex.: VITE_API_URL=https://api.example.com, VITE_WS_URL=wss://api.example.com/api/stream).
ARG VITE_API_URL=
ARG VITE_WS_URL=
ENV VITE_API_URL=$VITE_API_URL
ENV VITE_WS_URL=$VITE_WS_URL

# Build
COPY . .
RUN npm run build

# --- runtime ---
FROM nginx:alpine
COPY --from=builder /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 80
# `localhost` resolve para ::1 dentro do container e o nginx só escuta IPv4
# por padrão — força 127.0.0.1 pra healthcheck funcionar.
HEALTHCHECK --interval=15s --timeout=3s \
  CMD wget -qO- http://127.0.0.1/healthz || exit 1
