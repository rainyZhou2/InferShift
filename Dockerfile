FROM node:22-alpine AS console
WORKDIR /web
COPY web/package*.json ./
RUN npm ci --no-audit --no-fund
COPY web/index.html web/tsconfig.json ./
COPY web/src ./src
RUN npm run build

FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY internal ./internal
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags="-s -w" -o /bin/ ./cmd/infershift ./cmd/agent ./cmd/router ./cmd/scale

FROM scratch
COPY --from=console /web/dist /console
COPY --from=build /bin/infershift /infershift
COPY --from=build /bin/agent /agent
COPY --from=build /bin/router /router
COPY --from=build /bin/scale /scale
USER 65532:65532
EXPOSE 8443
ENTRYPOINT ["/infershift"]
