FROM eclipse-temurin:25.0.5.1_2-jdk-resolute AS build
WORKDIR /build
COPY --chmod=755 mvnw ./
COPY .mvn .mvn
COPY pom.xml ./
COPY src/main src/main
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -ntp -Dmaven.test.skip=true package

FROM eclipse-temurin:25.0.5.1_2-jre-resolute
RUN useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /build/target/*.jar app.jar
USER app
ENTRYPOINT ["java", "-jar", "app.jar"]
