FROM node:18-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
RUN npm run build

FROM node:18-alpine AS runner
WORKDIR /app
COPY package*.json ./
RUN npm ci --only=production --no-cache
COPY --from=builder /app/dist ./dist
ENV KAFKA_BROKER=kafka:9092
EXPOSE 3001
CMD ["node", "dist/app.js"]
