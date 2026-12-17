FROM --platform=$BUILDPLATFORM 047545107514.dkr.ecr.us-west-2.amazonaws.com/docker-hub/library/golang:1.26.5-alpine as builder
COPY . /src
WORKDIR /src
ARG VIEW
ARG TARGETOS
ARG TARGETARCH
RUN if [ "$VIEW" = "1" ]; then \
        GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags view -o gigapipe cmd/gigapipe/main.go ; \
    else \
        GOOS=$TARGETOS GOARCH=$TARGETARCH go build -o gigapipe cmd/gigapipe/main.go ; \
    fi

FROM 047545107514.dkr.ecr.us-west-2.amazonaws.com/docker-hub/library/alpine:3.21
COPY --from=builder /src/gigapipe /gigapipe
ENV PORT 3100
EXPOSE 3100
STOPSIGNAL SIGTERM
CMD ["/gigapipe"]
