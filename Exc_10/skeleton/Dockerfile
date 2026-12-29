# todo


# ---------- Stage 1: builder ----------
FROM golang:1.27 AS builder
WORKDIR /app
COPY . /app
RUN sh /app/scripts/build-application.sh


# ---------- Stage 2: run ----------
FROM alpine AS run
COPY --from=builder /app/ordersystem /ordersystem
EXPOSE 3000
CMD ["/ordersystem"]
