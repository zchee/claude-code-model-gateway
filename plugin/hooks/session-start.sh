#!/bin/sh
case ${HOME:-} in
  /) binary=/.claude/model-gateway/bin/model-gateway ;;
  *//*|*/./*|*/../*|*/.|*/..|*/) binary= ;;
  /*) binary=$HOME/.claude/model-gateway/bin/model-gateway ;;
  *) binary= ;;
esac
if [ -n "$binary" ] && [ -f "$binary" ] && [ -x "$binary" ]; then
  exec "$binary" hook session-start
fi
printf '%s\n' '{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Run go install github.com/zchee/claude-code-model-gateway@v0.57.0, then claude-code-model-gateway setup."}}'
