#!/bin/sh
case ${HOME:-} in
  /) binary=/.claude/claude-model-gateway/bin/model-gateway ;;
  *//*|*/./*|*/../*|*/.|*/..|*/) binary= ;;
  /*) binary=$HOME/.claude/claude-model-gateway/bin/model-gateway ;;
  *) binary= ;;
esac
if [ -n "$binary" ] && [ -f "$binary" ] && [ -x "$binary" ]; then
  exec "$binary" hook session-start
fi
printf '%s\n' '{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"Model Gateway binary is missing. Build claude-model-gateway from a local checkout as the README section Installation and Quick Start shows, then run its setup command through the full path of the binary you built."}}'
