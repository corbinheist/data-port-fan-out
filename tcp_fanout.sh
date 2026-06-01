#!/usr/bin/env bash

#
# TCP Fan-Out Splitter (Multiple Ports Version)
# For every SOURCE_PORT:
#   Connect to SRC_IP:SOURCE_PORT
#   Duplicate stream to DEST_IP:n for each dest, keeping the same port
#

# ---- CONFIGURATION ----

SRC_IP="192.168.1.150"
SRC_BIND_IP=""

# List ALL source ports here
SOURCE_PORTS=(
  29979
  29982
  29981
  29984
  29986
  29988  # add more ports as needed
)

# Optional labels aligned with SOURCE_PORTS (omit or leave empty for default label = port).
PORT_LABELS=(
  # "Radar-A"
  # "Radar-B"
  # "Radar-C"
  # "Radar-D"
  # "Radar-E"
  # "Radar-F"
)

# Enable a local TCP listener per port so multiple clients can connect.
# When enabled, clients connect to LISTEN_IP:LISTEN_PORT and receive a copy.
ENABLE_LISTENER=true
LISTEN_IP="0.0.0.0"

# If LISTEN_PORTS is empty, each port will match the SOURCE_PORTS entry.
LISTEN_PORTS=(
  # 27997
  # 27998
  # 27999
)

# Optional static destinations (each gets a copy).
ENABLE_FORWARD=true
DEST_IPS=(
  "10.42.1.4"
  #"192.168.1.152"
  # add more
)

# If DEST_PORTS is empty, each port will match the SOURCE_PORTS entry.
DEST_PORTS=(
  # 27997
  # 27998
  # 27999
)

# Max buffered chunks per output before a slow consumer is overflow-dropped
# (clean disconnect + resync). ~256 chunks ~= 1 MiB ~= a few seconds at 2 Mbps.
QUEUE_DEPTH=256

# Throughput monitor interval in seconds (0 to disable).
THROUGHPUT_INTERVAL=5

# Throughput log format: plain | json
THROUGHPUT_LOG_FORMAT="plain"

# Color mode for throughput logs (plain only): auto | always | never
THROUGHPUT_COLOR="auto"

# ---- FUNCTION ----

fanout_port() {
    local PORT="$1"
    local INDEX="$2"
    local LISTEN_PORT=""
    local LABEL=""

    echo "[INFO] Fan-out worker starting for source port ${PORT}..."

    while true; do
        local PY_ARGS=( "--source" "${SRC_IP}" "--source-port" "${PORT}" )
        if [[ -n "${SRC_BIND_IP}" ]]; then
            PY_ARGS+=( "--source-bind-ip" "${SRC_BIND_IP}" )
        fi

        if [[ "${ENABLE_LISTENER}" == "true" ]]; then
            if [[ ${#LISTEN_PORTS[@]} -gt 0 ]]; then
                LISTEN_PORT="${LISTEN_PORTS[$INDEX]}"
            else
                LISTEN_PORT="${PORT}"
            fi
            PY_ARGS+=( "--listen-ip" "${LISTEN_IP}" "--listen-port" "${LISTEN_PORT}" )
        fi

        if [[ "${ENABLE_FORWARD}" == "true" ]]; then
            local DEST_PORT=""
            if [[ ${#DEST_PORTS[@]} -gt 0 ]]; then
                DEST_PORT="${DEST_PORTS[$INDEX]}"
            else
                DEST_PORT="${PORT}"
            fi
            for IP in "${DEST_IPS[@]}"; do
                PY_ARGS+=( "--dest" "${IP}:${DEST_PORT}" )
            done
        fi

        if [[ ${#PORT_LABELS[@]} -gt 0 ]]; then
            LABEL="${PORT_LABELS[$INDEX]}"
            if [[ -n "${LABEL}" ]]; then
                PY_ARGS+=( "--label" "${LABEL}" )
            fi
        fi

        echo "[INFO] Starting fan-out for source ${SRC_IP}:${PORT}"
        if [[ "${ENABLE_LISTENER}" == "true" ]]; then
            echo "[INFO] Listener enabled on ${LISTEN_IP}:${LISTEN_PORT}"
        fi
        if [[ "${ENABLE_FORWARD}" == "true" ]]; then
            echo "[INFO] Forwarding enabled to ${#DEST_IPS[@]} destination(s)"
        fi

        python ./tcp_fanout.py "${PY_ARGS[@]}" \
            --queue-depth "${QUEUE_DEPTH}" \
            --throughput-interval "${THROUGHPUT_INTERVAL}" \
            --log-format "${THROUGHPUT_LOG_FORMAT}" \
            --color "${THROUGHPUT_COLOR}"

        echo "[WARN] Fan-out exited for ${SRC_IP}:${PORT}. Restarting in 2 seconds..."
        sleep 2
    done
}

# ---- MAIN ----

# Validate labels length if provided
if [[ ${#PORT_LABELS[@]} -gt 0 && ${#PORT_LABELS[@]} -ne ${#SOURCE_PORTS[@]} ]]; then
    echo "[ERROR] PORT_LABELS length (${#PORT_LABELS[@]}) must match SOURCE_PORTS length (${#SOURCE_PORTS[@]})"
    exit 2
fi

# Start a separate background worker for each port
INDEX=0
for PORT in "${SOURCE_PORTS[@]}"; do
    fanout_port "$PORT" "$INDEX" &
    echo "[INFO] Started fan-out worker for port ${PORT} (PID $!)"
    INDEX=$((INDEX + 1))
done

# Keep script alive
wait
