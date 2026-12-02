FROM node:22-alpine AS builder
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/customer-service/package.json ./services/customer-service/

RUN npm install --omit=dev --workspace=@pulsecrm/shared --workspace=@pulsecrm/customer-service

COPY shared ./shared
COPY services/customer-service ./services/customer-service

FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production
ENV PORT=3002

COPY --from=builder --chown=node:node /app /app
USER node

EXPOSE 3002
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:3002/health').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"

CMD ["node", "services/customer-service/src/server.js"]
