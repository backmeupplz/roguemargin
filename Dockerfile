FROM oven/bun:1.4.5-slim@sha256:b780593f3e10918cbdaec3d5a08d52224b9198069a65eb47812085c2ec007643
# pull every Debian security fix the base image lacks (openssl, zlib1g, libzstd1, ...); later DSAs only need a no_cache rebuild
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y -o Dpkg::Options::=--force-confdef -o Dpkg::Options::=--force-confold && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY src src
COPY public public
ENV DASH_DB=/data/dash.db PORT=8080 NODE_ENV=production
# unprivileged: the app only needs to read /app and write /data
USER bun
EXPOSE 8080
CMD ["bun", "src/dash.ts"]
