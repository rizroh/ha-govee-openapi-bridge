#!/usr/bin/with-contenv bashio
set -euo pipefail

if ! bashio::config.has_value 'govee_api_key'; then
    bashio::log.fatal "Missing required option 'govee_api_key'. Please configure your Govee Developer API Key in the add-on Configuration tab."
    exit 1
fi

if ! bashio::services.available 'mqtt'; then
    bashio::log.fatal "MQTT service is not available. Please install and start the Mosquitto broker add-on first."
    exit 1
fi

GOVEE_API_KEY="$(bashio::config 'govee_api_key')"
MQTT_HOST="$(bashio::services mqtt 'host')"
MQTT_PORT="$(bashio::services mqtt 'port')"
MQTT_USERNAME="$(bashio::services mqtt 'username' || true)"
MQTT_PASSWORD="$(bashio::services mqtt 'password' || true)"
MQTT_SSL="$(bashio::services mqtt 'ssl' 2>/dev/null || echo 'false')"

if [ -z "${MQTT_HOST}" ]; then
    bashio::log.fatal "Failed to retrieve MQTT broker host from Supervisor service discovery."
    exit 1
fi

if [ -z "${MQTT_PORT}" ]; then
    MQTT_PORT="1883"
fi

export GOVEE_API_KEY
export MQTT_HOST
export MQTT_PORT
export MQTT_USERNAME
export MQTT_PASSWORD
export MQTT_SSL
export RUST_LOG="${RUST_LOG:-info}"

bashio::log.info "Starting Govee OpenAPI Bridge (MQTT broker: ${MQTT_HOST}:${MQTT_PORT}, SSL: ${MQTT_SSL})"

exec /usr/local/bin/govee_openapi_bridge
