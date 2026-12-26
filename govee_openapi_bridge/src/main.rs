mod govee;
mod ha;

use anyhow::{anyhow, Context, Result};
use govee::{
    apply_capabilities_to_state, ActiveColorMode, DeviceState, GoveeClient, GoveeDevice,
    GoveeEventPayload, SecretString, GOVEE_EVENT_MQTT_HOST, GOVEE_EVENT_MQTT_PORT,
};
use ha::{
    build_discovery_payload, build_state_payload, device_availability_topic, discovery_topic,
    extract_slug_from_command_topic, mireds_to_kelvin, state_topic, HaLightCommand,
    BRIDGE_AVAILABILITY_TOPIC, COMMAND_WILDCARD_TOPIC, HA_STATUS_TOPIC,
};
use rumqttc::{AsyncClient, Event, Incoming, LastWill, MqttOptions, QoS, Transport};
use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, RwLock};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const POLL_INTERVAL_SECS: u64 = 30;
const POST_COMMAND_VERIFY_DELAY_SECS: u64 = 2;

#[derive(Clone)]
struct BridgeConfig {
    govee_api_key: SecretString,
    mqtt_host: String,
    mqtt_port: u16,
    mqtt_username: String,
    mqtt_password: SecretString,
    mqtt_ssl: bool,
}

impl BridgeConfig {
    fn from_env() -> Result<Self> {
        let govee_api_key = SecretString::new(
            env::var("GOVEE_API_KEY")
                .unwrap_or_default()
                .trim()
                .to_string(),
        );
        if govee_api_key.is_empty() {
            return Err(anyhow!("GOVEE_API_KEY environment variable is empty"));
        }

        let mqtt_host = env::var("MQTT_HOST")
            .unwrap_or_else(|_| "core-mosquitto".to_string())
            .trim()
            .to_string();
        if mqtt_host.is_empty() {
            return Err(anyhow!("MQTT_HOST environment variable is empty"));
        }

        let mqtt_port = env::var("MQTT_PORT")
            .unwrap_or_else(|_| "1883".to_string())
            .trim()
            .parse::<u16>()
            .context("Invalid MQTT_PORT value")?;

        let mqtt_username = env::var("MQTT_USERNAME").unwrap_or_default();
        let mqtt_password = SecretString::new(env::var("MQTT_PASSWORD").unwrap_or_default());
        let mqtt_ssl = env::var("MQTT_SSL")
            .unwrap_or_else(|_| "false".to_string())
            .trim()
            .eq_ignore_ascii_case("true");

        Ok(Self {
            govee_api_key,
            mqtt_host,
            mqtt_port,
            mqtt_username,
            mqtt_password,
            mqtt_ssl,
        })
    }
}

struct BridgeState {
    devices_by_slug: HashMap<String, GoveeDevice>,
    slug_by_device_id: HashMap<String, String>,
    states_by_slug: HashMap<String, DeviceState>,
}

impl BridgeState {
    fn new(devices: Vec<GoveeDevice>) -> Self {
        let mut devices_by_slug = HashMap::new();
        let mut slug_by_device_id = HashMap::new();
        let mut states_by_slug = HashMap::new();

        for dev in devices {
            slug_by_device_id.insert(dev.device_id.clone(), dev.slug_id.clone());
            states_by_slug.insert(dev.slug_id.clone(), DeviceState::default());
            devices_by_slug.insert(dev.slug_id.clone(), dev);
        }

        Self {
            devices_by_slug,
            slug_by_device_id,
            states_by_slug,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Install rustls ring crypto provider once before creating any TLS clients.
    // Using ring avoids CMake/Clang build dependencies on Alpine ARM/i386 hosts.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let config = BridgeConfig::from_env()?;
    info!(
        mqtt_host = %config.mqtt_host,
        mqtt_port = config.mqtt_port,
        mqtt_ssl = config.mqtt_ssl,
        "Initializing Govee OpenAPI Bridge (Rust)"
    );

    let govee_client = GoveeClient::new(config.govee_api_key.clone())?;

    // Fetch devices on startup with retry in case network isn't ready yet.
    let devices = fetch_devices_with_retry(&govee_client).await;
    if devices.is_empty() {
        warn!("No Govee light devices were returned by the official Govee OpenAPI");
    } else {
        for dev in &devices {
            info!(
                name = %dev.name,
                sku = %dev.sku,
                slug = %dev.slug_id,
                brightness = dev.capabilities.brightness.is_some(),
                rgb = dev.capabilities.color_rgb,
                color_temp = dev.capabilities.color_temp_kelvin.is_some(),
                event_capable = dev.capabilities.has_event,
                "Discovered Govee light device"
            );
        }
    }

    let shared_state = Arc::new(RwLock::new(BridgeState::new(devices)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Setup local Home Assistant Mosquitto MQTT client.
    let ha_client_id = format!("govee_openapi_bridge_{}", &Uuid::new_v4().simple().to_string()[..8]);
    let mut ha_mqtt_opts = MqttOptions::new(ha_client_id, &config.mqtt_host, config.mqtt_port);
    ha_mqtt_opts.set_keep_alive(Duration::from_secs(30));
    ha_mqtt_opts.set_clean_session(true);
    ha_mqtt_opts.set_last_will(LastWill::new(
        BRIDGE_AVAILABILITY_TOPIC,
        "offline",
        QoS::AtLeastOnce,
        true,
    ));
    if !config.mqtt_username.is_empty() {
        ha_mqtt_opts.set_credentials(&config.mqtt_username, config.mqtt_password.expose());
    }
    if config.mqtt_ssl {
        ha_mqtt_opts.set_transport(Transport::tls_with_default_config());
    }

    let (ha_mqtt_client, mut ha_eventloop) = AsyncClient::new(ha_mqtt_opts, 128);

    // Spawn Govee real-time event subscriber (mqtts://mqtt.openapi.govee.com:8883).
    let govee_event_task = tokio::spawn(run_govee_event_subscriber(
        config.govee_api_key.clone(),
        govee_client.clone(),
        ha_mqtt_client.clone(),
        shared_state.clone(),
        shutdown_rx.clone(),
    ));

    // Spawn periodic state sync task (keeps states accurate even for SKUs without event push).
    let poll_task = tokio::spawn(run_periodic_state_sync(
        govee_client.clone(),
        ha_mqtt_client.clone(),
        shared_state.clone(),
        shutdown_rx.clone(),
    ));

    // Spawn local Mosquitto MQTT event loop with automatic reconnect.
    let ha_loop_client = ha_mqtt_client.clone();
    let ha_loop_govee = govee_client.clone();
    let ha_loop_state = shared_state.clone();
    let mut ha_shutdown_rx = shutdown_rx.clone();
    let ha_mqtt_task = tokio::spawn(async move {
        let mut backoff_secs = 2u64;
        loop {
            tokio::select! {
                _ = ha_shutdown_rx.changed() => {
                    if *ha_shutdown_rx.borrow() {
                        break;
                    }
                }
                event = ha_eventloop.poll() => {
                    match event {
                        Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                            backoff_secs = 2;
                            info!("Connected to Home Assistant Mosquitto MQTT broker");
                            if let Err(e) = on_ha_mqtt_connected(
                                &ha_loop_client,
                                &ha_loop_govee,
                                &ha_loop_state,
                            ).await {
                                error!("Error during HA MQTT connect setup: {e:#}");
                            }
                        }
                        Ok(Event::Incoming(Incoming::Publish(publish))) => {
                            let topic = publish.topic.clone();
                            let payload = publish.payload.to_vec();
                            let c = ha_loop_client.clone();
                            let g = ha_loop_govee.clone();
                            let s = ha_loop_state.clone();
                            tokio::spawn(async move {
                                handle_ha_mqtt_message(&topic, &payload, &c, &g, &s).await;
                            });
                        }
                        Ok(_) => {}
                        Err(e) => {
                            warn!(
                                retry_in_secs = backoff_secs,
                                "Home Assistant MQTT connection error: {e}; reconnecting"
                            );
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                                _ = ha_shutdown_rx.changed() => {
                                    if *ha_shutdown_rx.borrow() {
                                        break;
                                    }
                                }
                            }
                            backoff_secs = (backoff_secs * 2).min(60);
                        }
                    }
                }
            }
        }
    });

    // Wait for SIGTERM or SIGINT.
    wait_for_shutdown_signal().await;
    info!("Shutdown signal received, marking bridge offline and stopping");

    let _ = ha_mqtt_client
        .publish(
            BRIDGE_AVAILABILITY_TOPIC,
            QoS::AtLeastOnce,
            true,
            "offline",
        )
        .await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let _ = shutdown_tx.send(true);
    let _ = ha_mqtt_client.disconnect().await;

    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        let _ = tokio::join!(ha_mqtt_task, govee_event_task, poll_task);
    })
    .await;

    info!("Govee OpenAPI Bridge stopped cleanly");
    Ok(())
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn fetch_devices_with_retry(client: &GoveeClient) -> Vec<GoveeDevice> {
    let mut backoff_secs = 5u64;
    for attempt in 1..=5 {
        match client.fetch_light_devices().await {
            Ok(devices) => return devices,
            Err(e) => {
                error!(
                    attempt,
                    retry_in_secs = backoff_secs,
                    "Failed to fetch Govee devices: {e:#}"
                );
                if attempt < 5 {
                    tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                    backoff_secs = (backoff_secs * 2).min(60);
                }
            }
        }
    }
    Vec::new()
}

async fn on_ha_mqtt_connected(
    ha_client: &AsyncClient,
    govee_client: &GoveeClient,
    shared_state: &Arc<RwLock<BridgeState>>,
) -> Result<()> {
    ha_client
        .subscribe(COMMAND_WILDCARD_TOPIC, QoS::AtLeastOnce)
        .await
        .context("Failed to subscribe to command wildcard topic")?;
    ha_client
        .subscribe(HA_STATUS_TOPIC, QoS::AtLeastOnce)
        .await
        .context("Failed to subscribe to Home Assistant status topic")?;

    ha_client
        .publish(BRIDGE_AVAILABILITY_TOPIC, QoS::AtLeastOnce, true, "online")
        .await
        .context("Failed to publish bridge online availability")?;

    publish_all_discovery(ha_client, shared_state).await;
    sync_all_device_states(govee_client, ha_client, shared_state, true).await;

    Ok(())
}

async fn publish_all_discovery(ha_client: &AsyncClient, shared_state: &Arc<RwLock<BridgeState>>) {
    let devices: Vec<GoveeDevice> = {
        let guard = shared_state.read().await;
        guard.devices_by_slug.values().cloned().collect()
    };

    for dev in devices {
        let topic = discovery_topic(&dev);
        let payload = build_discovery_payload(&dev);
        match serde_json::to_vec(&payload) {
            Ok(bytes) => {
                if let Err(e) = ha_client
                    .publish(&topic, QoS::AtLeastOnce, true, bytes)
                    .await
                {
                    error!(slug = %dev.slug_id, "Failed to publish HA discovery config: {e}");
                } else {
                    info!(
                        name = %dev.name,
                        sku = %dev.sku,
                        entity = format!("light.govee_{}", dev.slug_id),
                        "Published Home Assistant MQTT Auto-Discovery"
                    );
                }
            }
            Err(e) => error!(slug = %dev.slug_id, "Failed to serialize discovery config: {e}"),
        }

        // Default device availability to online until Govee reports offline.
        let avail_topic = device_availability_topic(&dev);
        let avail = {
            let guard = shared_state.read().await;
            guard
                .states_by_slug
                .get(&dev.slug_id)
                .and_then(|s| s.online)
                .unwrap_or(true)
        };
        let _ = ha_client
            .publish(
                avail_topic,
                QoS::AtLeastOnce,
                true,
                if avail { "online" } else { "offline" },
            )
            .await;
    }
}

async fn publish_device_state(
    ha_client: &AsyncClient,
    device: &GoveeDevice,
    state: &DeviceState,
) {
    let avail_topic = device_availability_topic(device);
    let online = state.online.unwrap_or(true);
    let _ = ha_client
        .publish(
            avail_topic,
            QoS::AtLeastOnce,
            true,
            if online { "online" } else { "offline" },
        )
        .await;

    let topic = state_topic(device);
    let payload = build_state_payload(device, state);
    match serde_json::to_vec(&payload) {
        Ok(bytes) => {
            if let Err(e) = ha_client
                .publish(&topic, QoS::AtLeastOnce, true, bytes)
                .await
            {
                error!(slug = %device.slug_id, "Failed to publish device state: {e}");
            } else {
                debug!(
                    name = %device.name,
                    sku = %device.sku,
                    payload = %payload,
                    "Published light state to MQTT"
                );
            }
        }
        Err(e) => error!(slug = %device.slug_id, "Failed to serialize state payload: {e}"),
    }
}

async fn sync_single_device_state(
    govee_client: &GoveeClient,
    ha_client: &AsyncClient,
    shared_state: &Arc<RwLock<BridgeState>>,
    slug: &str,
    force_publish: bool,
) {
    let device = {
        let guard = shared_state.read().await;
        guard.devices_by_slug.get(slug).cloned()
    };
    let Some(device) = device else {
        return;
    };

    match govee_client
        .fetch_device_state(&device.sku, &device.device_id)
        .await
    {
        Ok(payload) => {
            let (changed, state_snapshot) = {
                let mut guard = shared_state.write().await;
                let entry = guard
                    .states_by_slug
                    .entry(device.slug_id.clone())
                    .or_default();
                let changed = apply_capabilities_to_state(&device, entry, &payload.capabilities);
                (changed, entry.clone())
            };

            if changed || force_publish {
                publish_device_state(ha_client, &device, &state_snapshot).await;
            }
        }
        Err(e) => {
            warn!(
                name = %device.name,
                sku = %device.sku,
                "Failed to refresh Govee device state: {e:#}"
            );
        }
    }
}

async fn sync_all_device_states(
    govee_client: &GoveeClient,
    ha_client: &AsyncClient,
    shared_state: &Arc<RwLock<BridgeState>>,
    force_publish: bool,
) {
    let slugs: Vec<String> = {
        let guard = shared_state.read().await;
        guard.devices_by_slug.keys().cloned().collect()
    };

    for slug in slugs {
        sync_single_device_state(govee_client, ha_client, shared_state, &slug, force_publish)
            .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn run_periodic_state_sync(
    govee_client: GoveeClient,
    ha_client: AsyncClient,
    shared_state: Arc<RwLock<BridgeState>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(POLL_INTERVAL_SECS));
    // Skip first immediate tick since on_ha_mqtt_connected performs initial sync.
    interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = interval.tick() => {
                sync_all_device_states(&govee_client, &ha_client, &shared_state, false).await;
            }
        }
    }
}

async fn handle_ha_mqtt_message(
    topic: &str,
    payload: &[u8],
    ha_client: &AsyncClient,
    govee_client: &GoveeClient,
    shared_state: &Arc<RwLock<BridgeState>>,
) {
    if topic == HA_STATUS_TOPIC {
        if let Ok(msg) = std::str::from_utf8(payload) {
            if msg.trim().eq_ignore_ascii_case("online") {
                info!("Home Assistant came online, re-publishing discovery and device states");
                publish_all_discovery(ha_client, shared_state).await;
                sync_all_device_states(govee_client, ha_client, shared_state, true).await;
            }
        }
        return;
    }

    let Some(slug) = extract_slug_from_command_topic(topic) else {
        return;
    };

    let (device, current_state) = {
        let guard = shared_state.read().await;
        let Some(dev) = guard.devices_by_slug.get(slug).cloned() else {
            warn!(slug = %slug, "Received MQTT command for unknown device");
            return;
        };
        let st = guard
            .states_by_slug
            .get(slug)
            .cloned()
            .unwrap_or_default();
        (dev, st)
    };

    let cmd: HaLightCommand = match serde_json::from_slice(payload) {
        Ok(c) => c,
        Err(e) => {
            warn!(slug = %slug, "Ignoring invalid JSON command payload: {e}");
            return;
        }
    };

    info!(
        name = %device.name,
        sku = %device.sku,
        state = ?cmd.state,
        brightness = ?cmd.brightness,
        color = ?cmd.color,
        color_temp = ?cmd.color_temp,
        "Received Home Assistant command"
    );

    let mut actions = Vec::new();
    let mut optimistic = current_state;

    let requested_off = cmd
        .state
        .as_deref()
        .map(|s| s.eq_ignore_ascii_case("OFF"))
        .unwrap_or(false);
    let requested_on = cmd
        .state
        .as_deref()
        .map(|s| s.eq_ignore_ascii_case("ON"))
        .unwrap_or(false);

    if requested_off {
        actions.push(GoveeClient::cap_power(false));
        optimistic.power_on = Some(false);
    } else {
        let has_attr_change =
            cmd.brightness.is_some() || cmd.color.is_some() || cmd.color_temp.is_some();

        // Turn on explicitly if device is currently off/unknown, or if no other attribute is changed.
        if requested_on && (optimistic.power_on != Some(true) || !has_attr_change) {
            actions.push(GoveeClient::cap_power(true));
            optimistic.power_on = Some(true);
        }

        if let Some(raw_b) = cmd.brightness {
            if let Some((min_b, max_b)) = device.capabilities.brightness {
                let level = (raw_b.round() as i64).clamp(min_b as i64, max_b as i64) as u16;
                actions.push(GoveeClient::cap_brightness(level));
                optimistic.brightness = Some(level);
                optimistic.power_on = Some(true);
            }
        }

        if let Some(rgb) = cmd.color {
            if device.capabilities.color_rgb {
                actions.push(GoveeClient::cap_color_rgb(rgb.r, rgb.g, rgb.b));
                optimistic.rgb = Some((rgb.r, rgb.g, rgb.b));
                optimistic.color_mode = Some(ActiveColorMode::Rgb);
                optimistic.power_on = Some(true);
            }
        } else if let Some(mireds) = cmd.color_temp {
            if let Some((min_k, max_k)) = device.capabilities.color_temp_kelvin {
                let kelvin = mireds_to_kelvin(mireds, min_k, max_k);
                actions.push(GoveeClient::cap_color_temp(kelvin));
                optimistic.color_temp_kelvin = Some(kelvin);
                optimistic.color_mode = Some(ActiveColorMode::ColorTemp);
                optimistic.power_on = Some(true);
            }
        }
    }

    if actions.is_empty() {
        return;
    }

    let mut all_ok = true;
    for (idx, cap) in actions.into_iter().enumerate() {
        if idx > 0 {
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
        if let Err(e) = govee_client
            .control_device(&device.sku, &device.device_id, cap)
            .await
        {
            error!(
                name = %device.name,
                sku = %device.sku,
                "Failed to execute Govee control command: {e:#}"
            );
            all_ok = false;
        }
    }

    if all_ok {
        {
            let mut guard = shared_state.write().await;
            guard
                .states_by_slug
                .insert(device.slug_id.clone(), optimistic.clone());
        }
        publish_device_state(ha_client, &device, &optimistic).await;
    }

    // Schedule a verification poll shortly after control to reconcile with cloud state.
    let verify_govee = govee_client.clone();
    let verify_ha = ha_client.clone();
    let verify_state = shared_state.clone();
    let slug_owned = device.slug_id.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(POST_COMMAND_VERIFY_DELAY_SECS)).await;
        sync_single_device_state(&verify_govee, &verify_ha, &verify_state, &slug_owned, false)
            .await;
    });
}

/// Connects to Govee Official OpenAPI real-time event broker:
/// `mqtts://mqtt.openapi.govee.com:8883` using API Key as username & password,
/// subscribing to `GA/<API_KEY>` (never logged in plaintext).
async fn run_govee_event_subscriber(
    api_key: SecretString,
    govee_client: GoveeClient,
    ha_client: AsyncClient,
    shared_state: Arc<RwLock<BridgeState>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let client_id = format!(
        "govee_openapi_evt_{}",
        &Uuid::new_v4().simple().to_string()[..12]
    );
    let mut opts = MqttOptions::new(client_id, GOVEE_EVENT_MQTT_HOST, GOVEE_EVENT_MQTT_PORT);
    opts.set_keep_alive(Duration::from_secs(60));
    opts.set_clean_session(true);
    opts.set_credentials(api_key.expose(), api_key.expose());
    opts.set_transport(Transport::tls_with_default_config());

    let (event_client, mut eventloop) = AsyncClient::new(opts, 64);
    let event_topic = format!("GA/{}", api_key.expose());

    info!(
        host = GOVEE_EVENT_MQTT_HOST,
        port = GOVEE_EVENT_MQTT_PORT,
        "Starting Govee OpenAPI real-time event subscriber (topic: GA/[REDACTED])"
    );

    let mut backoff_secs = 2u64;
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let _ = event_client.disconnect().await;
                    break;
                }
            }
            event = eventloop.poll() => {
                match event {
                    Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                        backoff_secs = 2;
                        info!("Connected to Govee OpenAPI Event MQTT broker");
                        if let Err(e) = event_client.subscribe(&event_topic, QoS::AtLeastOnce).await {
                            error!("Failed to subscribe to Govee event topic (GA/[REDACTED]): {e}");
                        } else {
                            info!("Subscribed to Govee real-time event topic (GA/[REDACTED])");
                        }
                    }
                    Ok(Event::Incoming(Incoming::Publish(publish))) => {
                        let payload = publish.payload.to_vec();
                        let g = govee_client.clone();
                        let h = ha_client.clone();
                        let s = shared_state.clone();
                        tokio::spawn(async move {
                            handle_govee_realtime_event(&payload, &g, &h, &s).await;
                        });
                    }
                    Ok(_) => {}
                    Err(e) => {
                        warn!(
                            retry_in_secs = backoff_secs,
                            "Govee Event MQTT connection error: {e}; reconnecting"
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                            _ = shutdown_rx.changed() => {
                                if *shutdown_rx.borrow() {
                                    break;
                                }
                            }
                        }
                        backoff_secs = (backoff_secs * 2).min(60);
                    }
                }
            }
        }
    }
}

async fn handle_govee_realtime_event(
    payload: &[u8],
    govee_client: &GoveeClient,
    ha_client: &AsyncClient,
    shared_state: &Arc<RwLock<BridgeState>>,
) {
    let parsed: GoveeEventPayload = match serde_json::from_slice(payload) {
        Ok(p) => p,
        Err(e) => {
            debug!("Received non-JSON or unrecognized Govee event payload: {e}");
            return;
        }
    };

    let Some(device_id) = parsed.device.as_deref() else {
        debug!("Ignoring Govee event without device identifier");
        return;
    };

    let slug_opt = {
        let guard = shared_state.read().await;
        guard.slug_by_device_id.get(device_id).cloned()
    };

    let Some(slug) = slug_opt else {
        debug!(
            sku = ?parsed.sku,
            device = %device_id,
            "Received Govee real-time event for non-light or untracked device"
        );
        return;
    };

    info!(
        sku = ?parsed.sku,
        slug = %slug,
        capabilities = parsed.capabilities.len(),
        "Received real-time Govee event push"
    );

    // Apply any direct capability updates immediately if present in the push payload.
    let (applied_change, device_snapshot, state_snapshot) = {
        let mut guard = shared_state.write().await;
        let Some(dev) = guard.devices_by_slug.get(&slug).cloned() else {
            return;
        };
        let entry = guard.states_by_slug.entry(slug.clone()).or_default();
        let changed = apply_capabilities_to_state(&dev, entry, &parsed.capabilities);
        (changed, dev, entry.clone())
    };

    if applied_change {
        publish_device_state(ha_client, &device_snapshot, &state_snapshot).await;
    }

    // Also fetch latest state from Govee OpenAPI immediately to guarantee full sync.
    sync_single_device_state(govee_client, ha_client, shared_state, &slug, !applied_change).await;
}
