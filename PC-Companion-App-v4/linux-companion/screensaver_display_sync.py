"""
Screensaver -> OLED display power sync (single-machine hack, not a general feature).

Mirrors the Cinnamon screensaver lock state onto the SmallOLED-PCMonitor device's
display via its /api/display/on|off HTTP endpoint (separate from the UDP metrics
channel used elsewhere). Listens for the org.cinnamon.ScreenSaver "ActiveChanged"
D-Bus signal instead of polling a CLI command. Kept in its own file, with no
imports back into pc_stats_monitor_v4_linux.py, so it can be dropped entirely
without touching the main script beyond the single optional import/call site.

Requires the 'dbus-next' package (pip install dbus-next).
"""

import asyncio
import json
import os
import threading
import urllib.request

from dbus_next import BusType, Message, MessageType
from dbus_next.aio import MessageBus

# Not user-configurable by design - see module docstring.
SCREENSAVER_SYNC_ENABLED = True
SCREENSAVER_DBUS_SERVICE = "org.cinnamon.ScreenSaver"
SCREENSAVER_DBUS_PATH = "/org/cinnamon/ScreenSaver"
SCREENSAVER_HTTP_TIMEOUT_SEC = 3

_screensaver_thread_started = False


def _read_esp32_ip_quiet(config_file, default_esp32_ip):
    """Read esp32_ip straight from the config file, without any logging side effects."""
    try:
        if os.path.exists(config_file):
            with open(config_file, 'r') as f:
                return json.load(f).get("esp32_ip", default_esp32_ip)
    except Exception:
        pass
    return default_esp32_ip


def set_esp32_display(esp32_ip, turn_on):
    """Call the firmware's /api/display/on|off endpoint. Returns True on success."""
    url = f"http://{esp32_ip}/api/display/{'on' if turn_on else 'off'}"
    try:
        with urllib.request.urlopen(url, timeout=SCREENSAVER_HTTP_TIMEOUT_SEC) as resp:
            return 200 <= resp.status < 300
    except Exception as e:
        print(f"[screensaver-sync] Failed to set display {'on' if turn_on else 'off'}: {e}")
        return False


async def _watch_screensaver(config_file, default_esp32_ip):
    """Connect to the session bus and mirror ActiveChanged signals to the OLED display."""
    last_active_state = None  # unknown -> the initial sync below always applies

    async def sync_display(active):
        nonlocal last_active_state
        if active == last_active_state:
            return
        print(f"[screensaver-sync] DEBUG: state change detected "
              f"(was={last_active_state}, now={'active' if active else 'inactive'}) "
              f"-> requesting display {'off' if active else 'on'}")
        esp32_ip = _read_esp32_ip_quiet(config_file, default_esp32_ip)
        if set_esp32_display(esp32_ip, turn_on=not active):
            last_active_state = active
            print(f"[screensaver-sync] Screensaver {'active' if active else 'inactive'} "
                  f"-> display {'off' if active else 'on'} (esp32_ip={esp32_ip})")
        else:
            print("[screensaver-sync] DEBUG: display API call failed, will retry on next state change")

    print(f"[screensaver-sync] DEBUG: connecting to session bus for {SCREENSAVER_DBUS_SERVICE} ...")
    bus = await MessageBus(bus_type=BusType.SESSION).connect()

    def on_message(message):
        if (message.message_type == MessageType.SIGNAL and
                message.path == SCREENSAVER_DBUS_PATH and
                message.interface == SCREENSAVER_DBUS_SERVICE and
                message.member == "ActiveChanged" and message.body):
            active = message.body[0]
            print(f"[screensaver-sync] DEBUG: ActiveChanged signal received, active={active}")
            asyncio.ensure_future(sync_display(active))

    bus.add_message_handler(on_message)

    match_rule = (
        "type='signal',"
        f"interface='{SCREENSAVER_DBUS_SERVICE}',"
        "member='ActiveChanged',"
        f"path='{SCREENSAVER_DBUS_PATH}'"
    )
    match_reply = await bus.call(Message(
        destination="org.freedesktop.DBus",
        path="/org/freedesktop/DBus",
        interface="org.freedesktop.DBus",
        member="AddMatch",
        signature="s",
        body=[match_rule],
    ))
    if match_reply.message_type == MessageType.ERROR:
        raise RuntimeError(f"AddMatch failed: {match_reply.error_name} {match_reply.body}")
    print(f"[screensaver-sync] DEBUG: signal match registered: {match_rule}")

    # Sync once to whatever the current state already is, then wait for changes.
    try:
        active_reply = await bus.call(Message(
            destination=SCREENSAVER_DBUS_SERVICE,
            path=SCREENSAVER_DBUS_PATH,
            interface=SCREENSAVER_DBUS_SERVICE,
            member="GetActive",
        ))
        if active_reply.message_type == MessageType.ERROR:
            raise RuntimeError(f"GetActive failed: {active_reply.error_name} {active_reply.body}")
        initial_active = active_reply.body[0]
        print(f"[screensaver-sync] DEBUG: initial GetActive() = {initial_active}")
        await sync_display(initial_active)
    except Exception as e:
        print(f"[screensaver-sync] WARNING: could not read initial screensaver state: {e}")

    print("[screensaver-sync] DEBUG: listening for ActiveChanged events...")

    await asyncio.get_event_loop().create_future()  # run forever


def _screensaver_watcher_thread(config_file, default_esp32_ip):
    print(f"[screensaver-sync] DEBUG: watcher thread started (config_file={config_file}, "
          f"default_esp32_ip={default_esp32_ip})")
    try:
        asyncio.run(_watch_screensaver(config_file, default_esp32_ip))
    except Exception as e:
        print(f"[screensaver-sync] WARNING: D-Bus watcher stopped ({e}); display sync disabled for this run.")


def start_screensaver_watcher(config_file, default_esp32_ip):
    """Start the screensaver-sync background thread once, if enabled."""
    global _screensaver_thread_started
    if not SCREENSAVER_SYNC_ENABLED:
        print("[screensaver-sync] DEBUG: SCREENSAVER_SYNC_ENABLED is False, not starting")
        return
    if _screensaver_thread_started:
        print("[screensaver-sync] DEBUG: start_screensaver_watcher() called again, thread already running")
        return
    _screensaver_thread_started = True
    threading.Thread(
        target=_screensaver_watcher_thread,
        args=(config_file, default_esp32_ip),
        name="screensaver-sync",
        daemon=True,
    ).start()