# Stage 1: Compile TypeScript → JavaScript
FROM node:20-alpine AS ts-builder
WORKDIR /build
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src/ ./src/
RUN npm run build

# Stage 2: Build a custom K6 binary with the xk6-kafka extension
FROM golang:1.22-alpine AS k6-builder
RUN apk add --no-cache git
RUN go install go.k6.io/xk6/cmd/xk6@latest
RUN xk6 build \
    --with github.com/mostafa/xk6-kafka \
    --output /tmp/k6

# Stage 3: Minimal runtime image
FROM alpine:3.19
COPY --from=k6-builder /tmp/k6    /usr/local/bin/k6
COPY --from=ts-builder /build/dist /scripts
ENTRYPOINT ["k6"]
