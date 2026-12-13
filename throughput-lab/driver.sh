#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec "${JAVA_HOME:?Use JDK 21}/bin/java" -Xms128m -Xmx512m -XX:+UseG1GC -Dlogback.configurationFile=driver-logback.xml -Dloader.main=dev.eventlab.LabDriver -cp "${LAB_JAR:-target/event-lab.jar}" org.springframework.boot.loader.launch.PropertiesLauncher "$@"
