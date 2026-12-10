FROM node:26-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY . .
RUN npm run build && npm prune --omit=dev && npm cache clean --force

# Note: runs as root on purpose — existing deployments bind-mount a data/
# directory whose files were written by the previous root-running image.
RUN mkdir -p /app/data

ENV NODE_ENV=production

EXPOSE 4500
EXPOSE 4510

CMD ["node", "dist/index.js"]
