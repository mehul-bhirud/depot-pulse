FROM node:24-bookworm-slim
WORKDIR /app
COPY --chown=node:node package*.json ./
RUN npm ci --omit=dev
COPY --chown=node:node src ./src
COPY --chown=node:node public ./public
RUN mkdir -p /app/data && chown node:node /app/data
USER node
ENV DATABASE_PATH=/app/data/board.sqlite
EXPOSE 3000
CMD ["node", "src/entrypoint.mjs"]
