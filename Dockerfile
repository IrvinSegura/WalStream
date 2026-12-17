# WalStream's image, built from source: `docker compose -f deploy/docker-compose.yml --profile demo up`.
# The build stage compiles with the same JDK the Gradle toolchain asks for; the image only has a JRE.
# Base images are pinned by digest; bump the tag and the digest together, by hand. The runtime stage also takes
# Ubuntu's pending security fixes, so two builds of one commit can differ in those packages.

FROM eclipse-temurin:25-jdk-noble@sha256:0538ad255ad3893e3598b0b46f0314ae258481d483428c28f0ec3743602ac210 AS build
WORKDIR /src
COPY . .
# Downloads Gradle and the dependencies on the first build; tests run in CI, not here.
RUN ./gradlew --no-daemon --quiet :walstream-cli:installDist

FROM eclipse-temurin:25-jre-noble@sha256:4d4dcd22a86e89648ddee73ca484ae307df38d26c33a7475fe0b0458d2da2c0e
# Ubuntu's security fixes that the base image does not have yet, then a user of its own, which owns only the
# directory the file sinks write to.
RUN apt-get update \
    && apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /var/lib/walstream walstream
COPY --from=build /src/walstream-cli/build/install/walstream /opt/walstream
USER walstream
WORKDIR /var/lib/walstream
EXPOSE 8090
ENTRYPOINT ["/opt/walstream/bin/walstream"]
CMD ["run", "--config", "/etc/walstream/walstream.yml"]
