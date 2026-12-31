FROM node:25-bookworm-slim
WORKDIR /app
COPY *.mjs *.html *.css *.js ./
RUN node --test test.mjs
USER node
CMD ["node","server.mjs"]
