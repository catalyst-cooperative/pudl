#!/bin/bash
# usage: shot.sh url out.png [w] [h]
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --disable-gpu --user-data-dir=/tmp/chrome-prof-$$ --no-first-run --hide-scrollbars --window-size="${3:-1400},${4:-1300}" --virtual-time-budget=6000 --screenshot="$2" "$1" >/dev/null 2>&1
