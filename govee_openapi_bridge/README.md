# Govee OpenAPI Bridge (Home Assistant Add-on, Rust)

使用 **Rust** 實作嘅輕量級 Home Assistant Add-on，直接透過 **Govee 官方 Developer OpenAPI** 與 **Mosquitto MQTT Broker** 進行雙向橋接。

## 功能特色

- **純 API Key 驗證**：完全唔需要 Govee email／密碼，亦唔使用舊版 `app2.govee.com` 登入 API，只用 `GOVEE_API_KEY`。
- **自動發掘裝置**：啟動時自動向 `https://openapi.api.govee.com/router/api/v1/user/devices` 拉取帳號下所有支援嘅 Govee 燈具。
- **即時事件訂閱 + 狀態同步**：透過 TLS (`mqtts://mqtt.openapi.govee.com:8883`) 訂閱 Govee 官方 Event MQTT (`GA/<API_KEY>`)，並配合操作後即時狀態回報與低頻背景校驗，有效減少 Home Assistant 狀態延遲。
- **Home Assistant MQTT Auto-Discovery (`light`)**：自動註冊燈具實體，支援開關（`powerSwitch`）、亮度（`brightness`）、色溫（`colorTemperatureK`）及 RGB 顏色（`colorRgb`），並以 `SKU + Device ID` 固定 `unique_id` 與 `default_entity_id`。
- **高穩定性與安全性**：自動斷線重連、API 錯誤容錯、敏感資料（API Key 與 MQTT 密碼）絕不輸出明文至 Log。

## 前置需求

1. 已安裝並啟動 Home Assistant 官方 **Mosquitto broker** Add-on，並已於 **設定 → 裝置與服務** 設定好 **MQTT** 整合。
2. 已於 Govee Home App（個人檔案 → 設定 → 申請 API 金鑰）取得 **Govee Developer API Key**。

## 安裝步驟（透過 GitHub 自訂 Add-on Repository）

1. 喺 Home Assistant 打開 **設定（Settings）→ 附加元件（Add-ons / Apps）→ 附加元件商店（Add-on Store）**。
2. 點擊右上角 **⋮** 選單 → **存放區（Repositories）**。
3. 貼上以下 GitHub Repository 網址，點擊 **新增（Add）** 後關閉視窗並重新整理頁面：
   ```text
   https://github.com/rizroh/ha-govee-openapi-bridge
   ```
4. 喺商店內找到 **Govee OpenAPI Bridge Add-on** 區塊，點擊 **Govee OpenAPI Bridge** → **安裝（Install）**（會直接由 GitHub Container Registry 下載預先編譯好嘅 `aarch64`／`amd64` 映像，幾秒內即可安裝完成，無須本機編譯）。
5. 安裝完成後，進入 **設定（Configuration）** 分頁，於 `govee_api_key` 填入你嘅 Govee Developer API Key 並儲存。
6. 返回 **資訊（Info）** 分頁點擊 **啟動（Start）**（建議開啟「開機時啟動」與「看門狗」），並於 **日誌（Log）** 分頁確認裝置已成功發現及連線至 Mosquitto。

## 實體與 MQTT Topic 說明

- Auto-Discovery Topic：`homeassistant/light/govee_openapi_<sku>_<device_id>/config`
- 預設 Entity ID：`light.govee_<sku>_<device_id>`
- 狀態 Topic：`govee_openapi_bridge/<sku>_<device_id>/state`
- 控制 Topic：`govee_openapi_bridge/<sku>_<device_id>/set`
- 橋接器狀態 Topic：`govee_openapi_bridge/bridge/status`
