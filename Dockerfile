# WalStream's image, built from source: `docker compose -f deploy/docker-compose.yml --profile demo up`.
# The build stage compiles with the same JDK the Gradle toolchain asks for; the image only has a JRE.
# Base images are pinned by digest; Dependabot updates the tag and the digest together.

FROM eclipse-temurin:25-jdk-noble@sha256:4ddc1a8bdaf283421df5487411aff10b797ccf1e06a339041005114c8f489b5c AS build
WORKDIR /src
COPY . .
# Downloads Gradle and the dependencies on the first build; tests run in CI, not here.
RUN ./gradlew --no-daemon --quiet :walstream-cli:installDist

FROM eclipse-temurin:25-jre-noble@sha256:f3dd0838e69b881cc382237d5901e74ae3705b1056ad964b2e0e523b174fef99
# A user of its own, which owns only the directory the file sinks write to.
RUN useradd --system --uid 10001 --create-home --home-dir /var/lib/walstream walstream
COPY --from=build /src/walstream-cli/build/install/walstream /opt/walstream
USER walstream
WORKDIR /var/lib/walstream
EXPOSE 8090
ENTRYPOINT ["/opt/walstream/bin/walstream"]
CMD ["run", "--config", "/etc/walstream/walstream.yml"]
