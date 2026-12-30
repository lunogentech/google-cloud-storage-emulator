FROM maven:3-eclipse-temurin-21
ARG SDK_VERSION=2.82.0
WORKDIR /suite
COPY pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DoutputDirectory=lib -Dsdk.version=${SDK_VERSION}
COPY src src
RUN javac --release 21 -Xlint:-deprecation -nowarn -proc:none -cp 'lib/*' -d classes src/*.java
CMD ["java", "-XX:+UseSerialGC", "-cp", "classes:lib/*", "Main"]
