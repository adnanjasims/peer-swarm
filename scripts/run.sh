#!/usr/bin/env bash
set -euo pipefail

#resolve JDK 21 on macOS Homebrew if JAVA_HOME is unset
if [ -z "${JAVA_HOME:-}" ] && [ -d "/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home" ]; then
  export JAVA_HOME="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT_DIR"

CMD="${1:-bench}"
shift || true

#compile cleanly if jar is missing
if [ ! -f "target/peer-swarm-1.0.0.jar" ]; then
  mvn -q -DskipTests package
fi

exec java -Xmx512m -cp target/peer-swarm-1.0.0.jar dev.peerswarm.SwarmCli "$CMD" "$@"
