#!/bin/sh
# Give the browser a display before anything else starts.
#
# nodriver runs Chrome headed by design, and that is the right default here:
# Akamai reads the headless signal, and headless Chrome announces itself in the
# User-Agent as "HeadlessChrome". A container has no display, so Chrome would
# either fail to start or have to fall back to headless and wear that label.
#
# Xvfb costs a few megabytes and removes the choice: the browser stays headed
# and looks like a browser.
set -e

if [ -z "$DISPLAY" ] && command -v Xvfb >/dev/null 2>&1; then
    Xvfb :99 -screen 0 1920x1080x24 -nolisten tcp >/dev/null 2>&1 &
    DISPLAY=:99
    export DISPLAY
    # Wait for the socket rather than sleeping a fixed amount: on a cold start
    # Xvfb can take a moment, and a browser that launches first fails outright.
    i=0
    while [ ! -e /tmp/.X11-unix/X99 ] && [ "$i" -lt 40 ]; do
        i=$((i + 1))
        sleep 0.25
    done
    if [ ! -e /tmp/.X11-unix/X99 ]; then
        echo "warning: Xvfb did not come up; the browser will fall back to headless" >&2
        unset DISPLAY
    fi
fi

exec "$@"
