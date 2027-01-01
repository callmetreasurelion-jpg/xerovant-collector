FROM node:22-slim
WORKDIR /app
COPY package.json server.js depth.js auth.js stcore.js ./
COPY app.html ./private/app.html
ENV DB_FILE=/data/xerovant.db PORT=8080
VOLUME /data
EXPOSE 8080
CMD ["node","server.js"]
