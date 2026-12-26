use crate::govee::{ActiveColorMode, DeviceState, GoveeDevice};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const TOPIC_PREFIX: &str = "govee_openapi_bridge";
pub const BRIDGE_AVAILABILITY_TOPIC: &str = "govee_openapi_bridge/bridge/status";
pub const HA_STATUS_TOPIC: &str = "homeassistant/status";
pub const COMMAND_WILDCARD_TOPIC: &str = "govee_openapi_bridge/+/set";

#[derive(Debug, Clone, Deserialize)]
pub struct HaLightCommand {
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub brightness: Option<f64>,
    #[serde(default)]
    pub color: Option<HaRgbColor>,
    #[serde(default)]
    pub color_temp: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HaRgbColor {
    pub r: u8,
    pub g: u8,
    pub b: u8,
}

pub fn discovery_topic(device: &GoveeDevice) -> String {
    format!("homeassistant/light/govee_openapi_{}/config", device.slug_id)
}

pub fn state_topic(device: &GoveeDevice) -> String {
    format!("{TOPIC_PREFIX}/{}/state", device.slug_id)
}

pub fn command_topic(device: &GoveeDevice) -> String {
    format!("{TOPIC_PREFIX}/{}/set", device.slug_id)
}

pub fn device_availability_topic(device: &GoveeDevice) -> String {
    format!("{TOPIC_PREFIX}/{}/availability", device.slug_id)
}

pub fn extract_slug_from_command_topic(topic: &str) -> Option<&str> {
    let rest = topic.strip_prefix(TOPIC_PREFIX)?.strip_prefix('/')?;
    rest.strip_suffix("/set")
}

pub fn kelvin_to_mireds(kelvin: u32) -> u32 {
    if kelvin == 0 {
        return 370;
    }
    ((1_000_000.0 / kelvin as f64).round() as u32).max(1)
}

pub fn mireds_to_kelvin(mireds: f64, min_k: u32, max_k: u32) -> u32 {
    if mireds <= 0.0 {
        return min_k;
    }
    let k = (1_000_000.0 / mireds).round() as u32;
    k.clamp(min_k, max_k)
}

/// Builds the Home Assistant MQTT Auto-Discovery JSON payload for a Govee light.
/// Uses `default_entity_id` (HA Core 2025.10+ / 2026.4+ standard) and `unique_id`
/// keyed by SKU + device ID so entity IDs remain stable across restarts.
pub fn build_discovery_payload(device: &GoveeDevice) -> Value {
    let mut supported_color_modes: Vec<&str> = Vec::new();
    if device.capabilities.color_rgb {
        supported_color_modes.push("rgb");
    }
    if device.capabilities.color_temp_kelvin.is_some() {
        supported_color_modes.push("color_temp");
    }
    if supported_color_modes.is_empty() {
        if device.capabilities.brightness.is_some() {
            supported_color_modes.push("brightness");
        } else {
            supported_color_modes.push("onoff");
        }
    }

    let mut payload = json!({
        "name": Value::Null,
        "unique_id": format!("govee_openapi_{}", device.slug_id),
        "default_entity_id": format!("light.govee_{}", device.slug_id),
        "schema": "json",
        "state_topic": state_topic(device),
        "command_topic": command_topic(device),
        "availability": [
            { "topic": BRIDGE_AVAILABILITY_TOPIC },
            { "topic": device_availability_topic(device) }
        ],
        "availability_mode": "all",
        "supported_color_modes": supported_color_modes,
        "optimistic": false,
        "qos": 1,
        "device": {
            "identifiers": [
                format!("govee_openapi_{}", device.slug_id),
                device.device_id
            ],
            "name": device.name,
            "manufacturer": "Govee",
            "model": device.sku,
            "sw_version": "Govee OpenAPI Bridge 1.0.0"
        }
    });

    let map = payload.as_object_mut().expect("JSON object");

    if let Some((_, max_b)) = device.capabilities.brightness {
        map.insert("brightness".to_string(), json!(true));
        map.insert("brightness_scale".to_string(), json!(max_b));
    }

    if let Some((min_k, max_k)) = device.capabilities.color_temp_kelvin {
        let min_mireds = kelvin_to_mireds(max_k);
        let max_mireds = kelvin_to_mireds(min_k);
        map.insert("min_mireds".to_string(), json!(min_mireds));
        map.insert("max_mireds".to_string(), json!(max_mireds));
    }

    payload
}

/// Serializes the device's current state into a Home Assistant MQTT Light JSON payload.
pub fn build_state_payload(device: &GoveeDevice, state: &DeviceState) -> Value {
    let is_on = state.power_on.unwrap_or(false);
    let mut payload = json!({
        "state": if is_on { "ON" } else { "OFF" }
    });
    let map = payload.as_object_mut().expect("JSON object");

    if let Some(brightness) = state.brightness {
        if device.capabilities.brightness.is_some() {
            map.insert("brightness".to_string(), json!(brightness));
        }
    }

    match (&state.color_mode, state.rgb, state.color_temp_kelvin) {
        (Some(ActiveColorMode::ColorTemp), _, Some(kelvin))
            if device.capabilities.color_temp_kelvin.is_some() =>
        {
            map.insert("color_mode".to_string(), json!("color_temp"));
            map.insert("color_temp".to_string(), json!(kelvin_to_mireds(kelvin)));
        }
        (Some(ActiveColorMode::Rgb), Some((r, g, b)), _) if device.capabilities.color_rgb => {
            map.insert("color_mode".to_string(), json!("rgb"));
            map.insert("color".to_string(), json!({ "r": r, "g": g, "b": b }));
        }
        (_, Some((r, g, b)), _) if device.capabilities.color_rgb => {
            map.insert("color_mode".to_string(), json!("rgb"));
            map.insert("color".to_string(), json!({ "r": r, "g": g, "b": b }));
        }
        (_, _, Some(kelvin)) if device.capabilities.color_temp_kelvin.is_some() => {
            map.insert("color_mode".to_string(), json!("color_temp"));
            map.insert("color_temp".to_string(), json!(kelvin_to_mireds(kelvin)));
        }
        _ => {
            if !device.capabilities.color_rgb && device.capabilities.color_temp_kelvin.is_none() {
                if device.capabilities.brightness.is_some() {
                    map.insert("color_mode".to_string(), json!("brightness"));
                } else {
                    map.insert("color_mode".to_string(), json!("onoff"));
                }
            }
        }
    }

    payload
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::govee::LightCapabilities;

    fn sample_device() -> GoveeDevice {
        GoveeDevice {
            sku: "H0002".to_string(),
            device_id: "11:22:33:44:55:66:77:88".to_string(),
            slug_id: "h0002_1122334455667788".to_string(),
            name: "Sample Light".to_string(),
            capabilities: LightCapabilities {
                brightness: Some((1, 100)),
                color_rgb: true,
                color_temp_kelvin: Some((2000, 9000)),
                has_event: false,
            },
        }
    }

    #[test]
    fn discovery_payload_matches_ha_json_schema() {
        let dev = sample_device();
        let cfg = build_discovery_payload(&dev);

        assert_eq!(cfg["schema"], "json");
        assert_eq!(cfg["unique_id"], "govee_openapi_h0002_1122334455667788");
        assert_eq!(
            cfg["default_entity_id"],
            "light.govee_h0002_1122334455667788"
        );
        assert_eq!(cfg["brightness"], true);
        assert_eq!(cfg["brightness_scale"], 100);
        assert_eq!(cfg["min_mireds"], 111);
        assert_eq!(cfg["max_mireds"], 500);
        assert_eq!(cfg["supported_color_modes"], json!(["rgb", "color_temp"]));
        assert_eq!(cfg["device"]["model"], "H0002");
        assert_eq!(cfg["device"]["name"], "Sample Light");
    }

    #[test]
    fn state_payload_encodes_rgb_and_color_temp_cleanly() {
        let dev = sample_device();

        let rgb_state = DeviceState {
            online: Some(true),
            power_on: Some(true),
            brightness: Some(60),
            rgb: Some((10, 20, 255)),
            color_temp_kelvin: None,
            color_mode: Some(ActiveColorMode::Rgb),
        };
        let payload = build_state_payload(&dev, &rgb_state);
        assert_eq!(payload["state"], "ON");
        assert_eq!(payload["brightness"], 60);
        assert_eq!(payload["color_mode"], "rgb");
        assert_eq!(payload["color"], json!({ "r": 10, "g": 20, "b": 255 }));
        assert!(payload.get("color_temp").is_none());

        let ct_state = DeviceState {
            online: Some(true),
            power_on: Some(true),
            brightness: Some(80),
            rgb: Some((10, 20, 255)),
            color_temp_kelvin: Some(4000),
            color_mode: Some(ActiveColorMode::ColorTemp),
        };
        let payload = build_state_payload(&dev, &ct_state);
        assert_eq!(payload["color_mode"], "color_temp");
        assert_eq!(payload["color_temp"], 250);
        assert!(payload.get("color").is_none());
    }

    #[test]
    fn kelvin_mireds_conversion_clamps_properly() {
        assert_eq!(kelvin_to_mireds(4000), 250);
        assert_eq!(mireds_to_kelvin(250.0, 2000, 9000), 4000);
        assert_eq!(mireds_to_kelvin(50.0, 2000, 9000), 9000);
        assert_eq!(mireds_to_kelvin(1000.0, 2000, 9000), 2000);
    }

    #[test]
    fn parses_command_topic_slug() {
        assert_eq!(
            extract_slug_from_command_topic("govee_openapi_bridge/h0001_aabb/set"),
            Some("h0001_aabb")
        );
        assert_eq!(
            extract_slug_from_command_topic("govee_openapi_bridge/h0001_aabb/state"),
            None
        );
    }
}
