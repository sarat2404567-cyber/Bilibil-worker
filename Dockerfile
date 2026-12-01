FROM node:20-slim

# ffmpeg does the video+audio merge (stream-copy, piped — nothing on disk).
RUN apt-get update \
  && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY package.json package-lock.json* ./
RUN npm install --omit=dev

COPY server.js ./

# Render sets PORT at runtime; the server listens on process.env.PORT || 3000.
EXPOSE 3000

CMD ["node", "server.js"]
