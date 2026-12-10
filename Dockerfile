# WalStream's image, built from source: `docker compose -f deploy/docker-compose.yml --profile demo up`.
# The build stage compiles with the same JDK the Gradle toolchain asks for; the image only has a JRE.
# Base images are pinned by digest; Dependabot updates the tag and the digest together.

FROM eclipse-temurin:25-jdk-noble@sha256:e1a6ad3d4280bd8c0e501c240b51c85534caf2322a2ae9156fc64ed263f3892f AS build
WORKDIR /src
COPY . .
# Downloads Gradle and the dependencies on the first build; tests run in CI, not here.
RUN ./gradlew --no-daemon --quiet :walstream-cli:installDist

FROM eclipse-temurin:25-jre-noble@sha256:22979b66470fe2b26bfe2716793388ddcc131cc6965772f1d0383c8154138fdd
# A user of its own, which owns only the directory the file sinks write to.
RUN useradd --system --uid 10001 --create-home --home-dir /var/lib/walstream walstream
COPY --from=build /src/walstream-cli/build/install/walstream /opt/walstream
USER walstream
WORKDIR /var/lib/walstream
EXPOSE 8090
ENTRYPOINT ["/opt/walstream/bin/walstream"]
CMD ["run", "--config", "/etc/walstream/walstream.yml"]
