#!/bin/sh
# Exit immediately if any command fails
set -e

# Remove old containers if they exist (-f stops them first).
# Errors are hidden and ignored, because on the first run there is nothing to remove.
docker rm -f orderservice postgres-db 2>/dev/null || true

# Create the custom Docker network "order-net" only if it does not exist yet.
# Containers in the same network can reach each other by container name.
docker network inspect order-net >/dev/null 2>&1 || docker network create order-net



# Build the Docker image from the Dockerfile in this folder and tag it "orderservice"
docker build -t orderservice .


# Start the PostgreSQL container
#   -d                   run in the background
#   --name               container name
#   --env-file           load POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD, PGPORT
#   --network            attach it to our custom network
#   -p 5555:5555         publish port 5555
#   -v pg-data:...       store the database files in the named volume "pg-data"
docker run -d --name postgres-db --env-file debug.env --network order-net -p 5555:5555 -v pg-data:/var/lib/postgresql/18/docker postgres:18


# Wait until PostgreSQL accepts TCP connections
#   docker exec ...           run a command inside the running postgres-db container
#   pg_isready                checks if the database server is ready
#   -h 127.0.0.1 -U -d        check over TCP (not the socket) for user "docker" and database "order"
# The loop retries every second until pg_isready succeeds.
until docker exec postgres-db pg_isready -h 127.0.0.1 -U docker -d order; do
  sleep 1
done



# Start the orderservice container
#   --env-file debug.env      load the environment variables from the file
#   -e DB_HOST=postgres-db    override DB_HOST from the file: inside the network,
#                             the database is reached by its container name, not 127.0.0.1
#   --network order-net       same network as the database
#   -p 3000:3000              publish port 3000 so you can open http://localhost:3000
docker run -d --name orderservice --env-file debug.env -e DB_HOST=postgres-db \
  --network order-net -p 3000:3000 orderservice