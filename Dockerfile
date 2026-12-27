# ---- stage 1: build ----
    
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle ./
COPY gradle gradle
COPY app/build.gradle app/
RUN ./gradlew --no-daemon :app:dependencies
COPY app/src app/src
RUN ./gradlew --no-daemon installDist -x test

# ---- stage 2: run ----

FROM eclipse-temurin:21-jre
WORKDIR /opt/raft
COPY --from=build /src/app/build/install/app /opt/raft
ENTRYPOINT ["/opt/raft/bin/app"]