FROM rust:1-slim AS build
WORKDIR /app
# Shared build hosts: a parallel link storm stalls them, so cap the jobs (override with --build-arg).
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
# Build the dependencies once in their own layer, so a model change recompiles only the app.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src
COPY . .
RUN touch src/main.rs && cargo build --release

FROM debian:stable-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/app /usr/local/bin/app
# One binary: `ops` is the repair CLI, the same program called by that name.
RUN ln -s /usr/local/bin/app /usr/local/bin/ops
EXPOSE 8080
CMD ["app"]
