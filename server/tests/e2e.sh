#!/bin/sh
# End-to-end test for server mode. Starts a real server, two device stores and a scripted agent.
# Needs: a built `openboard` (core/) and `openboard-server`, python3. See e2e.py for options.
exec python3 "$(dirname "$0")/e2e.py" "$@"
