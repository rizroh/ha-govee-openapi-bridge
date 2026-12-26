use anyhow::{anyhow, Context, Result};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt;
use std::time::Duration;
use tracing::{debug, warn};
use uuid::Uuid;

pub const GOVEE_API_BASE_URL: &str = "https://openapi.api.govee.com";
pub const GOVEE_EVENT_MQTT_HOST: &str = "mqtt.openapi.govee.com";
pub const GOVEE_EVENT_MQTT_PORT: u16 = 8883;

/// Wrapper for sensitive secrets that prevents accidental plaintext logging.
#[derive(Clone)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct DevicesResponse {
    pub code: i32,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub data: Vec<RawDevice>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawDevice {
    pub sku: String,
    pub device: String,
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(rename = "type", default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<RawCapability>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RawCapability {
    #[serde(rename = "type")]
    pub cap_type: String,
    pub instance: String,
    #[serde(default)]
    pub parameters: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DeviceStateResponse {
    pub code: i32,
    #[serde(default)]
    pub msg: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub payload: Option<StatePayload>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StatePayload {
    #[allow(dead_code)]
    pub sku: String,
    #[allow(dead_code)]
    pub device: String,
    #[serde(default)]
    pub capabilities: Vec<StateCapability>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StateCapability {
    #[serde(rename = "type")]
    pub cap_type: String,
    pub instance: String,
    #[serde(default)]
    pub state: Option<Value>,
}

/// Incoming event payload from `mqtts://mqtt.openapi.govee.com:8883` (`GA/<API_KEY>`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoveeEventPayload {
    #[serde(default)]
    pub sku: Option<String>,
    #[serde(default)]
    pub device: Option<String>,
    #[allow(dead_code)]
    #[serde(default)]
    pub device_name: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<StateCapability>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateRequest {
    request_id: String,
    payload: StateRequestPayload,
}

#[derive(Debug, Clone, Serialize)]
struct StateRequestPayload {
    sku: String,
    device: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ControlRequest {
    request_id: String,
    payload: ControlRequestPayload,
}

#[derive(Debug, Clone, Serialize)]
struct ControlRequestPayload {
    sku: String,
    device: String,
    capability: ControlCapability,
}

#[derive(Debug, Clone, Serialize)]
pub struct ControlCapability {
    #[serde(rename = "type")]
    pub cap_type: String,
    pub instance: String,
    pub value: Value,
}

#[derive(Debug, Clone, Deserialize)]
struct ControlResponse {
    #[serde(default)]
    code: Option<i32>,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LightCapabilities {
    pub brightness: Option<(u16, u16)>,
    pub color_rgb: bool,
    pub color_temp_kelvin: Option<(u32, u32)>,
    pub has_event: bool,
}

#[derive(Debug, Clone)]
pub struct GoveeDevice {
    pub sku: String,
    pub device_id: String,
    pub slug_id: String,
    pub name: String,
    pub capabilities: LightCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveColorMode {
    Rgb,
    ColorTemp,
}

#[derive(Debug, Clone, Default)]
pub struct DeviceState {
    pub online: Option<bool>,
    pub power_on: Option<bool>,
    pub brightness: Option<u16>,
    pub rgb: Option<(u8, u8, u8)>,
    pub color_temp_kelvin: Option<u32>,
    pub color_mode: Option<ActiveColorMode>,
}

impl GoveeDevice {
    /// Parses a raw Govee OpenAPI device into a supported light device if applicable.
    pub fn from_raw(raw: RawDevice) -> Option<Self> {
        let mut power_switch = false;
        let mut brightness: Option<(u16, u16)> = None;
        let mut color_rgb = false;
        let mut color_temp_kelvin: Option<(u32, u32)> = None;
        let mut has_event = false;

        for cap in &raw.capabilities {
            match (cap.cap_type.as_str(), cap.instance.as_str()) {
                ("devices.capabilities.on_off", "powerSwitch") => {
                    power_switch = true;
                }
                ("devices.capabilities.range", "brightness") => {
                    let (min, max) = extract_range(&cap.parameters, 1, 100);
                    brightness = Some((min as u16, max as u16));
                }
                ("devices.capabilities.color_setting", "colorRgb") => {
                    color_rgb = true;
                }
                ("devices.capabilities.color_setting", "colorTemperatureK") => {
                    let (min, max) = extract_range(&cap.parameters, 2000, 9000);
                    color_temp_kelvin = Some((min.max(1000) as u32, max.max(2000) as u32));
                }
                ("devices.capabilities.event", _) => {
                    has_event = true;
                }
                _ => {}
            }
        }

        let is_light_type = raw
            .device_type
            .as_deref()
            .map(|t| t == "devices.types.light")
            .unwrap_or(false);
        let has_light_caps = brightness.is_some() || color_rgb || color_temp_kelvin.is_some();

        if !is_light_type && !(power_switch && has_light_caps) {
            return None;
        }

        if !power_switch {
            return None;
        }

        let slug_id = build_slug_id(&raw.sku, &raw.device);
        let fallback_name = format!(
            "Govee {} {}",
            raw.sku,
            &slug_id[slug_id.len().saturating_sub(4)..]
        );
        let name = raw
            .device_name
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty())
            .unwrap_or(fallback_name);

        Some(Self {
            sku: raw.sku,
            device_id: raw.device,
            slug_id,
            name,
            capabilities: LightCapabilities {
                brightness,
                color_rgb,
                color_temp_kelvin,
                has_event,
            },
        })
    }
}

/// Builds a deterministic, Home Assistant-safe slug from SKU and device ID.
pub fn build_slug_id(sku: &str, device_id: &str) -> String {
    let clean_sku: String = sku
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect();
    let clean_dev: String = device_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect();
    format!("{clean_sku}_{clean_dev}")
}

fn extract_range(params: &Option<Value>, default_min: i64, default_max: i64) -> (i64, i64) {
    let range = params.as_ref().and_then(|p| p.get("range"));
    let min = range
        .and_then(|r| r.get("min"))
        .and_then(Value::as_i64)
        .unwrap_or(default_min);
    let max = range
        .and_then(|r| r.get("max"))
        .and_then(Value::as_i64)
        .unwrap_or(default_max);
    if min <= max {
        (min, max)
    } else {
        (default_min, default_max)
    }
}

pub fn rgb_to_int(r: u8, g: u8, b: u8) -> u32 {
    ((r as u32) << 16) | ((g as u32) << 8) | (b as u32)
}

pub fn int_to_rgb(val: u32) -> (u8, u8, u8) {
    let r = ((val >> 16) & 0xFF) as u8;
    let g = ((val >> 8) & 0xFF) as u8;
    let b = (val & 0xFF) as u8;
    (r, g, b)
}

/// Merges capability states returned by either `/router/api/v1/device/state`
/// or an event message from `mqtt.openapi.govee.com` into `current`.
/// Returns `true` if any state field changed.
pub fn apply_capabilities_to_state(
    device: &GoveeDevice,
    current: &mut DeviceState,
    capabilities: &[StateCapability],
) -> bool {
    let mut changed = false;
    let mut saw_rgb: Option<(u8, u8, u8)> = None;
    let mut saw_ct: Option<u32> = None;

    for cap in capabilities {
        let Some(state_obj) = cap.state.as_ref() else {
            continue;
        };

        // Govee state API uses {"value": ...}; event API may use a list of {name, value}
        let val = match state_obj {
            Value::Object(map) => map.get("value"),
            Value::Array(items) => items.first().and_then(|item| item.get("value")),
            _ => None,
        };
        let Some(val) = val else {
            continue;
        };

        // Empty string in Govee API indicates the capability does not report a value.
        if val.is_null() || val.as_str().map(|s| s.is_empty()).unwrap_or(false) {
            continue;
        }

        match (cap.cap_type.as_str(), cap.instance.as_str()) {
            ("devices.capabilities.online", "online") => {
                let parsed = val
                    .as_bool()
                    .or_else(|| val.as_i64().map(|n| n != 0))
                    .or_else(|| val.as_str().map(|s| s.eq_ignore_ascii_case("true") || s == "1"));
                if let Some(online) = parsed {
                    if current.online != Some(online) {
                        current.online = Some(online);
                        changed = true;
                    }
                }
            }
            ("devices.capabilities.on_off", "powerSwitch") => {
                let parsed = val
                    .as_i64()
                    .map(|n| n != 0)
                    .or_else(|| val.as_bool())
                    .or_else(|| val.as_str().map(|s| s == "1" || s.eq_ignore_ascii_case("on")));
                if let Some(on) = parsed {
                    if current.power_on != Some(on) {
                        current.power_on = Some(on);
                        changed = true;
                    }
                }
            }
            ("devices.capabilities.range", "brightness") => {
                if let Some(b) = val.as_u64() {
                    let (min_b, max_b) = device.capabilities.brightness.unwrap_or((1, 100));
                    let clamped = (b as u16).clamp(min_b, max_b);
                    if current.brightness != Some(clamped) {
                        current.brightness = Some(clamped);
                        changed = true;
                    }
                }
            }
            ("devices.capabilities.color_setting", "colorRgb") => {
                if let Some(rgb_int) = val.as_u64() {
                    if rgb_int <= 0xFFFFFF {
                        saw_rgb = Some(int_to_rgb(rgb_int as u32));
                    }
                }
            }
            ("devices.capabilities.color_setting", "colorTemperatureK") => {
                if let Some(kelvin) = val.as_u64() {
                    if kelvin > 0 {
                        let (min_k, max_k) =
                            device.capabilities.color_temp_kelvin.unwrap_or((2000, 9000));
                        saw_ct = Some((kelvin as u32).clamp(min_k, max_k));
                    }
                }
            }
            _ => {}
        }
    }

    // Disambiguate RGB vs Color Temperature when Govee reports both or only one.
    match (saw_ct, saw_rgb) {
        (Some(ct), Some(rgb)) => {
            if current.color_temp_kelvin != Some(ct) {
                current.color_temp_kelvin = Some(ct);
                current.color_mode = Some(ActiveColorMode::ColorTemp);
                changed = true;
            }
            // Only overwrite RGB if it is non-black or mode was already RGB
            if rgb != (0, 0, 0) && current.rgb != Some(rgb) {
                current.rgb = Some(rgb);
                if current.color_mode.is_none() {
                    current.color_mode = Some(ActiveColorMode::Rgb);
                }
                changed = true;
            }
            if current.color_mode.is_none() {
                current.color_mode = Some(ActiveColorMode::ColorTemp);
                changed = true;
            }
        }
        (Some(ct), None) => {
            if current.color_temp_kelvin != Some(ct) {
                current.color_temp_kelvin = Some(ct);
                changed = true;
            }
            if current.color_mode != Some(ActiveColorMode::ColorTemp) {
                current.color_mode = Some(ActiveColorMode::ColorTemp);
                changed = true;
            }
        }
        (None, Some(rgb)) => {
            if current.rgb != Some(rgb) {
                current.rgb = Some(rgb);
                changed = true;
            }
            if current.color_mode != Some(ActiveColorMode::Rgb) {
                current.color_mode = Some(ActiveColorMode::Rgb);
                changed = true;
            }
        }
        (None, None) => {}
    }

    changed
}

#[derive(Clone)]
pub struct GoveeClient {
    http: Client,
    api_key: SecretString,
    base_url: String,
}

impl GoveeClient {
    pub fn new(api_key: SecretString) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(60))
            .build()
            .context("Failed to initialize HTTP client")?;

        Ok(Self {
            http,
            api_key,
            base_url: GOVEE_API_BASE_URL.to_string(),
        })
    }

    /// Calls `GET /router/api/v1/user/devices` using only `Govee-API-Key`.
    pub async fn fetch_light_devices(&self) -> Result<Vec<GoveeDevice>> {
        let url = format!("{}/router/api/v1/user/devices", self.base_url);
        let resp = self
            .http
            .get(&url)
            .header("Govee-API-Key", self.api_key.expose())
            .header("Content-Type", "application/json")
            .send()
            .await
            .context("HTTP request to Govee devices endpoint failed")?;

        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(anyhow!(
                "Govee API returned 401 Unauthorized. Please check your govee_api_key."
            ));
        }
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(anyhow!(
                "Govee API rate limit exceeded (429) while fetching devices."
            ));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Govee devices endpoint returned HTTP {}: {}",
                status.as_u16(),
                body
            ));
        }

        let parsed: DevicesResponse = resp
            .json()
            .await
            .context("Failed to deserialize Govee devices response")?;

        if parsed.code != 200 {
            return Err(anyhow!(
                "Govee devices API error (code {}): {}",
                parsed.code,
                parsed.message.unwrap_or_else(|| "unknown error".to_string())
            ));
        }

        let total = parsed.data.len();
        let lights: Vec<GoveeDevice> = parsed
            .data
            .into_iter()
            .filter_map(GoveeDevice::from_raw)
            .collect();

        debug!(
            total_devices = total,
            light_devices = lights.len(),
            "Parsed Govee devices"
        );

        Ok(lights)
    }

    /// Calls `POST /router/api/v1/device/state` for a single device.
    pub async fn fetch_device_state(&self, sku: &str, device_id: &str) -> Result<StatePayload> {
        let url = format!("{}/router/api/v1/device/state", self.base_url);
        let req_body = StateRequest {
            request_id: Uuid::new_v4().to_string(),
            payload: StateRequestPayload {
                sku: sku.to_string(),
                device: device_id.to_string(),
            },
        };

        let resp = self
            .http
            .post(&url)
            .header("Govee-API-Key", self.api_key.expose())
            .header("Content-Type", "application/json")
            .json(&req_body)
            .send()
            .await
            .context("HTTP request to Govee device state endpoint failed")?;

        let status = resp.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(anyhow!("Govee state API rate limited (429) for {sku}"));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow!(
                "Govee state API returned HTTP {} for {}: {}",
                status.as_u16(),
                sku,
                body
            ));
        }

        let parsed: DeviceStateResponse = resp
            .json()
            .await
            .context("Failed to deserialize Govee device state response")?;

        if parsed.code != 200 {
            let msg = parsed
                .msg
                .or(parsed.message)
                .unwrap_or_else(|| "unknown error".to_string());
            return Err(anyhow!(
                "Govee state API error for {sku} (code {}): {msg}",
                parsed.code
            ));
        }

        parsed
            .payload
            .ok_or_else(|| anyhow!("Govee state API returned empty payload for {sku}"))
    }

    /// Calls `POST /router/api/v1/device/control` with one automatic retry on HTTP 429 / 5xx.
    pub async fn control_device(
        &self,
        sku: &str,
        device_id: &str,
        capability: ControlCapability,
    ) -> Result<()> {
        let url = format!("{}/router/api/v1/device/control", self.base_url);
        let mut last_err: Option<anyhow::Error> = None;

        for attempt in 1..=2 {
            let req_body = ControlRequest {
                request_id: Uuid::new_v4().to_string(),
                payload: ControlRequestPayload {
                    sku: sku.to_string(),
                    device: device_id.to_string(),
                    capability: capability.clone(),
                },
            };

            let resp = match self
                .http
                .post(&url)
                .header("Govee-API-Key", self.api_key.expose())
                .header("Content-Type", "application/json")
                .json(&req_body)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    last_err = Some(anyhow!("HTTP request failed: {e}"));
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(750)).await;
                        continue;
                    }
                    break;
                }
            };

            let status = resp.status();
            if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()) && attempt < 2
            {
                warn!(
                    sku = %sku,
                    instance = %capability.instance,
                    status = status.as_u16(),
                    "Transient Govee control error, retrying once"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(anyhow!(
                    "Govee control API returned HTTP {} for {} ({}): {}",
                    status.as_u16(),
                    sku,
                    capability.instance,
                    body
                ));
            }

            let parsed: ControlResponse = resp
                .json()
                .await
                .context("Failed to deserialize Govee control response")?;

            if let Some(code) = parsed.code {
                if code != 200 {
                    let msg = parsed
                        .msg
                        .or(parsed.message)
                        .unwrap_or_else(|| "unknown error".to_string());
                    return Err(anyhow!(
                        "Govee control API error for {sku} ({}): code {code} - {msg}",
                        capability.instance
                    ));
                }
            }

            return Ok(());
        }

        Err(last_err.unwrap_or_else(|| anyhow!("Govee control request failed")))
    }

    pub fn cap_power(on: bool) -> ControlCapability {
        ControlCapability {
            cap_type: "devices.capabilities.on_off".to_string(),
            instance: "powerSwitch".to_string(),
            value: json!(if on { 1 } else { 0 }),
        }
    }

    pub fn cap_brightness(level: u16) -> ControlCapability {
        ControlCapability {
            cap_type: "devices.capabilities.range".to_string(),
            instance: "brightness".to_string(),
            value: json!(level),
        }
    }

    pub fn cap_color_rgb(r: u8, g: u8, b: u8) -> ControlCapability {
        ControlCapability {
            cap_type: "devices.capabilities.color_setting".to_string(),
            instance: "colorRgb".to_string(),
            value: json!(rgb_to_int(r, g, b)),
        }
    }

    pub fn cap_color_temp(kelvin: u32) -> ControlCapability {
        ControlCapability {
            cap_type: "devices.capabilities.color_setting".to_string(),
            instance: "colorTemperatureK".to_string(),
            value: json!(kelvin),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_string_redacts_in_debug_and_display() {
        let secret = SecretString::new("super-secret-api-key".to_string());
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert_eq!(format!("{secret:?}"), "[REDACTED]");
        assert_eq!(secret.expose(), "super-secret-api-key");
    }

    #[test]
    fn slug_id_is_stable_for_sku_and_device_id() {
        assert_eq!(
            build_slug_id("H0001", "AA:BB:CC:DD:EE:FF:00:11"),
            "h0001_aabbccddeeff0011"
        );
        assert_eq!(
            build_slug_id("H0002", "11:22:33:44:55:66:77:88"),
            "h0002_1122334455667788"
        );
    }

    #[test]
    fn rgb_conversion_roundtrips() {
        let packed = rgb_to_int(255, 128, 64);
        assert_eq!(packed, 0xFF8040);
        assert_eq!(int_to_rgb(packed), (255, 128, 64));
    }

    #[test]
    fn parses_device_capabilities_and_state() {
        let raw: RawDevice = serde_json::from_value(json!({
            "sku": "H0001",
            "device": "AA:BB:CC:DD:EE:FF:00:11",
            "deviceName": "Sample Light",
            "type": "devices.types.light",
            "capabilities": [
                { "type": "devices.capabilities.on_off", "instance": "powerSwitch" },
                { "type": "devices.capabilities.range", "instance": "brightness", "parameters": { "range": { "min": 1, "max": 100 } } },
                { "type": "devices.capabilities.color_setting", "instance": "colorRgb" },
                { "type": "devices.capabilities.color_setting", "instance": "colorTemperatureK", "parameters": { "range": { "min": 2000, "max": 9000 } } }
            ]
        }))
        .unwrap();

        let dev = GoveeDevice::from_raw(raw).expect("sample device should be parsed as light");
        assert_eq!(dev.slug_id, "h0001_aabbccddeeff0011");
        assert_eq!(dev.name, "Sample Light");
        assert_eq!(dev.capabilities.brightness, Some((1, 100)));
        assert_eq!(dev.capabilities.color_temp_kelvin, Some((2000, 9000)));
        assert!(dev.capabilities.color_rgb);

        let caps: Vec<StateCapability> = serde_json::from_value(json!([
            { "type": "devices.capabilities.online", "instance": "online", "state": { "value": true } },
            { "type": "devices.capabilities.on_off", "instance": "powerSwitch", "state": { "value": 1 } },
            { "type": "devices.capabilities.range", "instance": "brightness", "state": { "value": 75 } },
            { "type": "devices.capabilities.color_setting", "instance": "colorRgb", "state": { "value": 16744448 } },
            { "type": "devices.capabilities.color_setting", "instance": "colorTemperatureK", "state": { "value": 0 } }
        ]))
        .unwrap();

        let mut state = DeviceState::default();
        assert!(apply_capabilities_to_state(&dev, &mut state, &caps));
        assert_eq!(state.online, Some(true));
        assert_eq!(state.power_on, Some(true));
        assert_eq!(state.brightness, Some(75));
        assert_eq!(state.rgb, Some((255, 128, 0)));
        assert_eq!(state.color_mode, Some(ActiveColorMode::Rgb));
    }
}
