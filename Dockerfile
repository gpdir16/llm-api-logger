FROM oven/bun:1.3
WORKDIR /app
COPY index.ts ./
COPY public ./public
EXPOSE 49342
CMD ["bun", "run", "index.ts"]
