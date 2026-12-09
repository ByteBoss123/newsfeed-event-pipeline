#!/usr/bin/env bash
# Build and test with the JDK alone (no Maven/Gradle downloads needed).
#   ./build.sh          compile + run tests + package build/feedpipe.jar
#   ./build.sh run      also run the pipeline on data/raw -> out/
set -euo pipefail
cd "$(dirname "$0")"
rm -rf build && mkdir -p build/classes build/test-classes
javac --release 17 -Xlint:all -Werror -d build/classes $(find src/main/java -name '*.java')
javac --release 17 -d build/test-classes -cp build/classes $(find src/test/java -name '*.java')
java -cp build/classes:build/test-classes feedpipe.Tests
jar --create --file build/feedpipe.jar --main-class feedpipe.Main -C build/classes .
if [[ "${1:-}" == "run" ]]; then
  java -Xmx4g -jar build/feedpipe.jar data/raw out
fi
