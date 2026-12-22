FROM eclipse-temurin:21-jdk-jammy AS build
WORKDIR /src
COPY gradle gradle
COPY gradlew build.gradle settings.gradle ./
COPY src/main src/main
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon installDist

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
COPY --from=build /src/build/install/raft-kv-store/ ./
ENV JAVA_TOOL_OPTIONS="-Xms32m -Xmx192m -XX:ActiveProcessorCount=2"
ENTRYPOINT ["java","-cp","lib/*","ru.shadrukhin.raft.Main"]
