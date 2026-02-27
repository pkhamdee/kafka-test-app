FROM node:20-alpine

WORKDIR /app

COPY package.json ./
RUN npm install --production

COPY --chown=node:node server.js ./
COPY --chown=node:node public/ ./public/

EXPOSE 3000

USER node

CMD ["node", "server.js"]
