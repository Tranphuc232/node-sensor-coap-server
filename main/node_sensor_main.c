/*
 * NODE SENSOR - ESP32-C6 CoAP Server (DHT11 Temperature & Humidity)
 *
 * Tinh nang chuan hoa theo THREAD_MESH_ARCHITECTURE_PLAN.md:
 * 1. Doc nhiet do, do am tu DHT11 tren GPIO10 dinh ky 5 giay mot lan voi Mutex bao ve.
 * 2. Cung cap CoAP GET /sensor tra ve JSON:
 *    {"node_id":"sensor-01","sensor":"DHT11","temperature_c":28.0,"humidity_pct":65.0,...}
 * 3. Phim BOOT (GPIO9) nhan giu 3 giay: Xoa sach dataset cu (Reset), bat che do Joiner
 *    cho phep Gateway Border Router uy quyen vao mang trong 60 giay voi PSKd "S7K4M9".
 * 4. Den LED trang thai (GPIO8):
 *    - Chop tat nhanh 200ms trong 60 giay khi dang cho ghep noi.
 *    - Sang dung (ON) khi da ket noi mang Thread thanh cong.
 *    - Tat khi chua co mang hoac mat ket noi.
 * 5. SRP Client: Tu dong dang ky va tai dang ky Host "sensor-01", Service "_sensor._udp:5683".
 * 6. Tu dong luu NVS va tu dong ket noi lai sau khi khoi dong lai.
 */

#include <stdio.h>
#include <stdint.h>
#include <stdbool.h>
#include <inttypes.h>
#include <math.h>
#include <string.h>
#include <strings.h>

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "freertos/timers.h"
#include "esp_timer.h"

#include "sdkconfig.h"
#include "esp_err.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_openthread.h"
#include "esp_openthread_lock.h"
#include "esp_openthread_netif_glue.h"
#include "esp_openthread_types.h"
#include "esp_ot_config.h"
#include "esp_vfs_eventfd.h"
#include "nvs_flash.h"
#include "nvs.h"
#include "driver/gpio.h"

#include "dht.h"

#include "openthread/coap.h"
#include "openthread/dataset.h"
#include "openthread/instance.h"
#include "openthread/ip6.h"
#include "openthread/message.h"
#include "openthread/thread.h"
#include "openthread/link.h"
#include "openthread/thread_ftd.h"
#include "openthread/srp_client.h"
#include "openthread/joiner.h"

#define TAG                     "NODE_SENSOR"
#define DHT_GPIO                GPIO_NUM_10
#define STATUS_LED_GPIO         GPIO_NUM_7 // Chân cắm LED đơn ngoài (Anode (+) qua trở 220-330R vào GPIO7, Cathode (-) nối GND)
#define PAIR_BUTTON_GPIO        GPIO_NUM_3

#define SENSOR_NODE_ID          "sensor-01"
#define NODE_JOINER_PSKD        "DATN2026"
#define NODE_VENDOR_NAME        "PTIT_SmartHome"
#define NODE_VENDOR_MODEL       "DHT11_Sensor"
#define NODE_VENDOR_SW          "v1.0.0"
#define NODE_SRP_NAME           "sensor-01"
#define NODE_SRP_TYPE           "_sensor._udp"

#define SENSOR_SAMPLE_PERIOD_MS 60000   /* Chu ky lay mau: 60000 ms (60 giay) */
#define SENSOR_STARTUP_DELAY_MS 2000   /* Cho on dinh nguon sau khi bat */
#define SENSOR_STALE_THRESH_MS  130000 /* Nguong coi la cu (stale) */
#define PAIR_HOLD_US            INT64_C(3000000) /* Nhan giu 3 giay */

/* ========================================================================= */
/*  Sensor Data & Mutex                                                      */
/* ========================================================================= */

typedef struct {
    float    temperature_c;
    float    humidity_pct;
    bool     has_valid_sample;
    bool     last_read_ok;
    uint32_t sample_seq;
    int64_t  last_success_ms;
    uint32_t read_error_count;
} sensor_data_t;

static sensor_data_t s_sensor_data = {
    .temperature_c    = 0.0f,
    .humidity_pct     = 0.0f,
    .has_valid_sample = false,
    .last_read_ok     = false,
    .sample_seq       = 0,
    .last_success_ms  = 0,
    .read_error_count = 0,
};

#define PAIR_EVT_START  (1U << 0)
#define PAIR_EVT_UNPAIR (1U << 1)

static SemaphoreHandle_t s_sensor_mutex = NULL;
static otIp6Address s_gateway_addr;
static bool s_has_gateway_addr = false;
static volatile bool s_pairing_in_progress = false;
static volatile bool s_announce_acked = false;
static volatile bool s_announce_pending = false;
static volatile bool s_announce_started = false;
static volatile bool s_announce_in_flight = false;
static volatile bool s_was_attached = false;
static TaskHandle_t s_pair_task_handle = NULL;
static QueueHandle_t s_join_result_queue = NULL;
static volatile bool s_pair_restart_requested = false;
static volatile bool s_pair_abort_requested = false;
static volatile bool s_ot_ready = false;

#define NVS_SENSOR_NS "sensor_store"

static void gateway_addr_save_nvs(const otIp6Address *addr)
{
    nvs_handle_t h;
    if (nvs_open(NVS_SENSOR_NS, NVS_READWRITE, &h) == ESP_OK) {
        nvs_set_blob(h, "gw_addr", addr, sizeof(otIp6Address));
        nvs_commit(h);
        nvs_close(h);
        ESP_LOGI(TAG, "Saved Gateway IPv6 address to NVS");
    }
}

static bool gateway_addr_load_nvs(otIp6Address *out_addr)
{
    nvs_handle_t h;
    if (nvs_open(NVS_SENSOR_NS, NVS_READONLY, &h) == ESP_OK) {
        size_t len = sizeof(otIp6Address);
        esp_err_t err = nvs_get_blob(h, "gw_addr", out_addr, &len);
        nvs_close(h);
        if (err == ESP_OK && len == sizeof(otIp6Address)) {
            ESP_LOGI(TAG, "Loaded Gateway IPv6 address from NVS");
            return true;
        }
    }
    return false;
}

static void gateway_addr_clear_nvs(void)
{
    nvs_handle_t h;
    if (nvs_open(NVS_SENSOR_NS, NVS_READWRITE, &h) == ESP_OK) {
        nvs_erase_key(h, "gw_addr");
        nvs_commit(h);
        nvs_close(h);
    }
    s_has_gateway_addr = false;
    memset(&s_gateway_addr, 0, sizeof(s_gateway_addr));
    ESP_LOGI(TAG, "Cleared cached Gateway IPv6 address from NVS");
}

static inline int64_t get_current_time_ms(void)
{
    return esp_timer_get_time() / 1000;
}

/* ========================================================================= */
/*  Status LED (GPIO 8)                                                      */
/* ========================================================================= */

typedef enum {
    LED_MODE_OFF,
    LED_MODE_ON,
    LED_MODE_BLINK_SEARCHING,
    LED_MODE_BLINK_PAIRING
} led_mode_t;

static volatile led_mode_t s_led_mode = LED_MODE_BLINK_SEARCHING;

static void status_led_init(void)
{
    const gpio_config_t cfg = {
        .pin_bit_mask = (1ULL << STATUS_LED_GPIO),
        .mode         = GPIO_MODE_OUTPUT,
        .pull_up_en   = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_DISABLE,
    };
    gpio_config(&cfg);
    gpio_set_level(STATUS_LED_GPIO, 0);
    ESP_LOGI(TAG, "Single Status LED initialized on GPIO%d", STATUS_LED_GPIO);
}

static void status_led_task(void *arg)
{
    (void)arg;
    uint32_t toggle = 0;
    for (;;) {
        switch (s_led_mode) {
        case LED_MODE_BLINK_PAIRING:
            toggle ^= 1;
            gpio_set_level(STATUS_LED_GPIO, toggle);
            vTaskDelay(pdMS_TO_TICKS(150));
            break;
        case LED_MODE_BLINK_SEARCHING:
            toggle ^= 1;
            gpio_set_level(STATUS_LED_GPIO, toggle);
            vTaskDelay(pdMS_TO_TICKS(750));
            break;
        case LED_MODE_ON:
            gpio_set_level(STATUS_LED_GPIO, 1);
            vTaskDelay(pdMS_TO_TICKS(500));
            break;
        case LED_MODE_OFF:
        default:
            gpio_set_level(STATUS_LED_GPIO, 0);
            vTaskDelay(pdMS_TO_TICKS(500));
            break;
        }
    }
}

/* ========================================================================= */
/*  DHT11 Sampling Task                                                      */
/* ========================================================================= */

static bool sensor_get_gateway_ip(otInstance *instance, otIp6Address *out_addr)
{
    // Ưu tiên 1: Lấy địa chỉ SRP Server từ Thread Network Data (Border Router Gateway là SRP Server)
    const otSockAddr *srp_srv = otSrpClientGetServerAddress(instance);
    if (srp_srv != NULL && !otIp6IsAddressUnspecified(&srp_srv->mAddress)) {
        *out_addr = srp_srv->mAddress;
        return true;
    }
    // Ưu tiên 2: Sử dụng địa chỉ Mesh-Local EID của Gateway đã học được qua CoAP hoặc tải từ NVS
    if (s_has_gateway_addr && !otIp6IsAddressUnspecified(&s_gateway_addr)) {
        *out_addr = s_gateway_addr;
        return true;
    }
    return false;
}

static void sensor_report_resp_cb(void *aContext, otMessage *aMessage,
                                  const otMessageInfo *aMessageInfo, otError aResult)
{
    (void)aContext;
    s_announce_in_flight = false;
    if (aResult != OT_ERROR_NONE || aMessage == NULL ||
        otCoapMessageGetCode(aMessage) != OT_COAP_CODE_CHANGED) return;
    char status[16] = {0};
    uint16_t offset = otMessageGetOffset(aMessage);
    uint16_t length = otMessageGetLength(aMessage) - offset;
    if (length == 0 || length >= sizeof(status)) return;
    if (otMessageRead(aMessage, offset, status, length) != length) return;
    if (strcmp(status, "accepted") == 0) {
        s_announce_acked = true;
        s_announce_pending = false;
        if (aMessageInfo != NULL && !otIp6IsAddressUnspecified(&aMessageInfo->mPeerAddr)) {
            if (!s_has_gateway_addr || memcmp(&s_gateway_addr, &aMessageInfo->mPeerAddr, sizeof(otIp6Address)) != 0) {
                s_gateway_addr = aMessageInfo->mPeerAddr;
                s_has_gateway_addr = true;
                gateway_addr_save_nvs(&s_gateway_addr);
            }
        }
    } else if (strcmp(status, "pending") == 0) {
        s_announce_pending = true;
    } else if (strcmp(status, "rejected") == 0) {
        s_announce_pending = false;
    }
}

static void sensor_send_coap_report(const char *payload, bool confirmable, bool log_sent)
{
    if (!s_ot_ready || s_pairing_in_progress) {
        return;
    }
    if (!esp_openthread_lock_acquire(pdMS_TO_TICKS(150))) {
        return;
    }
    otInstance *instance = esp_openthread_get_instance();
    if (instance == NULL ||
        !otDatasetIsCommissioned(instance) ||
        otThreadGetDeviceRole(instance) < OT_DEVICE_ROLE_CHILD) {
        esp_openthread_lock_release();
        return;
    }

    otMessageInfo msg_info = {0};
    msg_info.mPeerPort = 5683;

    otIp6Address gw_addr;
    bool is_unicast = sensor_get_gateway_ip(instance, &gw_addr);
    if (is_unicast) {
        msg_info.mPeerAddr = gw_addr;
    } else {
        // Fallback: Realm-Local All-Routers Multicast ff03::2 (bắt buộc NON per RFC 7252)
        otIp6AddressFromString("ff03::2", &msg_info.mPeerAddr);
    }

    bool use_con = confirmable && is_unicast;

    otMessage *msg = otCoapNewMessage(instance, NULL);
    if (msg != NULL) {
        otCoapMessageInit(msg,
                          use_con ? OT_COAP_TYPE_CONFIRMABLE : OT_COAP_TYPE_NON_CONFIRMABLE,
                          OT_COAP_CODE_POST);
        otCoapMessageGenerateToken(msg, OT_COAP_DEFAULT_TOKEN_LENGTH);
        otCoapMessageAppendUriPathOptions(msg, "report");
        otCoapMessageSetPayloadMarker(msg);
        char identified_payload[80];
        snprintf(identified_payload, sizeof(identified_payload), "%s", payload);
        const otExtAddress *joiner_id = otJoinerGetId(instance);
        if (joiner_id != NULL) {
            size_t used = strlen(identified_payload);
            snprintf(identified_payload + used, sizeof(identified_payload) - used,
                     "|id=%02x%02x%02x%02x%02x%02x%02x%02x",
                     joiner_id->m8[0], joiner_id->m8[1], joiner_id->m8[2], joiner_id->m8[3],
                     joiner_id->m8[4], joiner_id->m8[5], joiner_id->m8[6], joiner_id->m8[7]);
        }
        otMessageAppend(msg, identified_payload, (uint16_t)strlen(identified_payload));

        otError err;
        if (use_con) {
            otCoapTxParameters tx_params = {
                .mAckTimeout                 = 2000,
                .mAckRandomFactorNumerator   = 3,
                .mAckRandomFactorDenominator = 2,
                .mMaxRetransmit              = 2,
            };
            err = otCoapSendRequestWithParameters(instance, msg, &msg_info,
                                                  sensor_report_resp_cb, NULL, &tx_params);
            if (err == OT_ERROR_NONE) {
                s_announce_in_flight = true;
            }
        } else {
            err = otCoapSendRequest(instance, msg, &msg_info, NULL, NULL);
        }

        if (err != OT_ERROR_NONE) {
            otMessageFree(msg);
        } else if (log_sent) {
            ESP_LOGI(TAG, "Reported DHT11 -> Gateway: %s (%s)", payload, use_con ? "CON" : "NON");
        }
    }
    esp_openthread_lock_release();
}

static void sensor_send_report(float temperature, float humidity, bool confirmable)
{
    char payload[48];
    snprintf(payload, sizeof(payload), "sensor:data:%.1f,%.1f", temperature, humidity);
    sensor_send_coap_report(payload, confirmable, true);
}

static void sensor_send_heartbeat(bool confirmable)
{
    sensor_send_coap_report("sensor:hb", confirmable, false);
}

static void sensor_heartbeat_task(void *pvParameters)
{
    (void)pvParameters;
    vTaskDelay(pdMS_TO_TICKS(2000));
    while (1) {
        vTaskDelay(pdMS_TO_TICKS(30000));
        if (s_was_attached && !s_pairing_in_progress) {
            sensor_send_heartbeat(true);
        }
    }
}

static void sensor_sampling_task(void *pvParameters)
{
    (void)pvParameters;
    vTaskDelay(pdMS_TO_TICKS(SENSOR_STARTUP_DELAY_MS));
    ESP_LOGI(TAG, "Sensor task started on GPIO%d (sampling every %d ms)",
             DHT_GPIO, SENSOR_SAMPLE_PERIOD_MS);

    while (1) {
        float humidity = 0.0f;
        float temperature = 0.0f;

        esp_err_t res = dht_read_float_data(DHT_TYPE_DHT11, DHT_GPIO, &humidity, &temperature);

        bool read_ok = (res == ESP_OK) &&
                       !isnan(temperature) && !isinf(temperature) &&
                       !isnan(humidity) && !isinf(humidity) &&
                       (humidity >= 0.0f && humidity <= 100.0f);

        int64_t now_ms = get_current_time_ms();

        if (xSemaphoreTake(s_sensor_mutex, portMAX_DELAY) == pdTRUE) {
            if (read_ok) {
                s_sensor_data.temperature_c    = temperature;
                s_sensor_data.humidity_pct     = humidity;
                s_sensor_data.has_valid_sample = true;
                s_sensor_data.last_read_ok     = true;
                s_sensor_data.sample_seq++;
                s_sensor_data.last_success_ms  = now_ms;

                ESP_LOGI(TAG, "DHT11 read OK: Temp=%.1f C, Humi=%.1f %% (seq=%" PRIu32 ")",
                         temperature, humidity, s_sensor_data.sample_seq);
            } else {
                s_sensor_data.last_read_ok = false;
                s_sensor_data.read_error_count++;
                ESP_LOGW(TAG, "DHT11 read failed: %s", esp_err_to_name(res));
            }
            xSemaphoreGive(s_sensor_mutex);
        }

        if (read_ok && s_ot_ready && s_was_attached && !s_pairing_in_progress) {
            sensor_send_report(temperature, humidity, !s_announce_acked);
        }

        vTaskDelay(pdMS_TO_TICKS(read_ok ? SENSOR_SAMPLE_PERIOD_MS : 5000));
    }
}

/* ========================================================================= */
/*  CoAP Server - resource /sensor (GET only)                                */
/* ========================================================================= */

static otCoapResource s_sensor_resource;
static otCoapResource s_unpair_resource;

static void unpair_request_handler(void *aContext, otMessage *aMessage,
                                   const otMessageInfo *aMessageInfo)
{
    (void)aContext;
    otInstance *instance = esp_openthread_get_instance();
    if (instance == NULL || aMessageInfo == NULL) return;

    uint16_t offset = otMessageGetOffset(aMessage);
    uint16_t length = otMessageGetLength(aMessage) - offset;
    char requested_id[20] = {0};
    bool id_matches = false;
    if (otCoapMessageGetCode(aMessage) == OT_COAP_CODE_POST && length == 19 &&
        otMessageRead(aMessage, offset, requested_id, length) == length &&
        memcmp(requested_id, "id=", 3) == 0) {
        const otExtAddress *joiner_id = otJoinerGetId(instance);
        if (joiner_id != NULL) {
            char own_id[17];
            snprintf(own_id, sizeof(own_id), "%02x%02x%02x%02x%02x%02x%02x%02x",
                     joiner_id->m8[0], joiner_id->m8[1], joiner_id->m8[2], joiner_id->m8[3],
                     joiner_id->m8[4], joiner_id->m8[5], joiner_id->m8[6], joiner_id->m8[7]);
            id_matches = memcmp(requested_id + 3, own_id, 16) == 0;
        }
    }

    otCoapCode code = id_matches ? OT_COAP_CODE_CHANGED : OT_COAP_CODE_FORBIDDEN;
    otCoapType resp_type = (otCoapMessageGetType(aMessage) == OT_COAP_TYPE_CONFIRMABLE)
                               ? OT_COAP_TYPE_ACKNOWLEDGMENT
                               : OT_COAP_TYPE_NON_CONFIRMABLE;
    otMessage *response = otCoapNewMessage(instance, NULL);
    if (response == NULL) return;
    otError err = otCoapMessageInitResponse(response, aMessage, resp_type, code);
    if (err == OT_ERROR_NONE) err = otCoapSendResponse(instance, response, aMessageInfo);
    if (err != OT_ERROR_NONE) {
        otMessageFree(response);
        return;
    }
    if (!id_matches) {
        ESP_LOGW(TAG, "Rejected /unpair: target Joiner ID does not match this node");
        return;
    }

    ESP_LOGW(TAG, "Received identity-matched /unpair; leaving Thread network");
    s_pair_abort_requested = true;
    if (s_join_result_queue != NULL) {
        otError abort_err = OT_ERROR_ABORT;
        xQueueOverwrite(s_join_result_queue, &abort_err);
    }
    if (s_pair_task_handle != NULL) {
        xTaskNotify(s_pair_task_handle, PAIR_EVT_UNPAIR, eSetBits);
    }
}

static void sensor_request_handler(void *aContext, otMessage *aMessage,
                                   const otMessageInfo *aMessageInfo)
{
    (void)aContext;
    otInstance *instance = esp_openthread_get_instance();
    otCoapCode  code     = otCoapMessageGetCode(aMessage);
    otCoapType  type     = otCoapMessageGetType(aMessage);

    // Lưu lại địa chỉ Gateway để gửi báo cáo trực tiếp (lưu cả vào NVS để nhớ sau khi mất điện)
    if (aMessageInfo != NULL) {
        if (!s_has_gateway_addr || memcmp(&s_gateway_addr, &aMessageInfo->mPeerAddr, sizeof(otIp6Address)) != 0) {
            s_gateway_addr = aMessageInfo->mPeerAddr;
            s_has_gateway_addr = true;
            gateway_addr_save_nvs(&s_gateway_addr);
        }
    }

    otCoapType resp_type = (type == OT_COAP_TYPE_CONFIRMABLE)
                               ? OT_COAP_TYPE_ACKNOWLEDGMENT
                               : OT_COAP_TYPE_NON_CONFIRMABLE;

    if (code != OT_COAP_CODE_GET) {
        ESP_LOGW(TAG, "Non-GET request (%d) on /sensor -> 4.05 Method Not Allowed", code);
        otMessage *response = otCoapNewMessage(instance, NULL);
        if (response != NULL) {
            otError err = otCoapMessageInitResponse(response, aMessage, resp_type, OT_COAP_CODE_METHOD_NOT_ALLOWED);
            if (err == OT_ERROR_NONE) {
                err = otCoapSendResponse(instance, response, aMessageInfo);
            }
            if (err != OT_ERROR_NONE) {
                otMessageFree(response);
            }
        }
        return;
    }

    ESP_LOGI(TAG, "GET /sensor requested");

    sensor_data_t snapshot;
    if (xSemaphoreTake(s_sensor_mutex, portMAX_DELAY) == pdTRUE) {
        snapshot = s_sensor_data;
        xSemaphoreGive(s_sensor_mutex);
    } else {
        memset(&snapshot, 0, sizeof(snapshot));
    }

    int64_t now_ms = get_current_time_ms();

    char json_buf[256];
    int len = 0;

    if (!snapshot.has_valid_sample) {
        len = snprintf(json_buf, sizeof(json_buf),
                       "{\"node_id\":\"%s\",\"sensor\":\"DHT11\",\"ready\":false,"
                       "\"sample_seq\":0,\"last_read_ok\":false,\"stale\":true}",
                       SENSOR_NODE_ID);
    } else {
        int64_t age_ms = now_ms - snapshot.last_success_ms;
        if (age_ms < 0) age_ms = 0;
        bool stale = (age_ms > SENSOR_STALE_THRESH_MS);

        len = snprintf(json_buf, sizeof(json_buf),
                       "{\"node_id\":\"%s\",\"sensor\":\"DHT11\",\"ready\":true,"
                       "\"temperature_c\":%.1f,\"humidity_pct\":%.1f,"
                       "\"sample_seq\":%" PRIu32 ",\"age_ms\":%" PRId64 ","
                       "\"last_read_ok\":%s,\"stale\":%s}",
                       SENSOR_NODE_ID,
                       snapshot.temperature_c,
                       snapshot.humidity_pct,
                       snapshot.sample_seq,
                       age_ms,
                       snapshot.last_read_ok ? "true" : "false",
                       stale ? "true" : "false");
    }

    if (len <= 0 || len >= (int)sizeof(json_buf)) {
        ESP_LOGE(TAG, "JSON buffer overflow or format error: %d", len);
        return;
    }

    otMessage *response = otCoapNewMessage(instance, NULL);
    if (response != NULL) {
        otError err = otCoapMessageInitResponse(response, aMessage, resp_type, OT_COAP_CODE_CONTENT);
        if (err == OT_ERROR_NONE) {
            err = otCoapMessageAppendContentFormatOption(response, OT_COAP_OPTION_CONTENT_FORMAT_JSON);
        }
        if (err == OT_ERROR_NONE) {
            err = otCoapMessageSetPayloadMarker(response);
        }
        if (err == OT_ERROR_NONE && len > 0 && len < (int)sizeof(json_buf)) {
            err = otMessageAppend(response, json_buf, (uint16_t)len);
        }
        if (err == OT_ERROR_NONE) {
            err = otCoapSendResponse(instance, response, aMessageInfo);
        }
        if (err == OT_ERROR_NONE) {
            ESP_LOGI(TAG, "Sent 2.05: Temp=%.1f, Humi=%.1f", snapshot.temperature_c, snapshot.humidity_pct);
        } else {
            ESP_LOGE(TAG, "Failed to send CoAP response: %d", (int)err);
            otMessageFree(response);
        }
    }
}

static void coap_server_init(void)
{
    otInstance *instance = esp_openthread_get_instance();

    memset(&s_sensor_resource, 0, sizeof(s_sensor_resource));
    s_sensor_resource.mUriPath = "sensor";
    s_sensor_resource.mHandler = sensor_request_handler;
    s_sensor_resource.mContext = NULL;
    s_sensor_resource.mNext    = NULL;
    otCoapAddResource(instance, &s_sensor_resource);

    memset(&s_unpair_resource, 0, sizeof(s_unpair_resource));
    s_unpair_resource.mUriPath = "unpair";
    s_unpair_resource.mHandler = unpair_request_handler;
    otCoapAddResource(instance, &s_unpair_resource);

    otCoapStart(instance, OT_DEFAULT_COAP_PORT);
    ESP_LOGI(TAG, "CoAP server started on port %d, paths: /sensor, /unpair", OT_DEFAULT_COAP_PORT);
}

/* ========================================================================= */
/*  SRP Client Registration                                                  */
/* ========================================================================= */

static otIp6Address s_node_srp_ipv6;
static otSrpClientService s_node_srp_service = {
    .mName         = NODE_SRP_TYPE,
    .mInstanceName = NODE_SRP_NAME,
    .mPort         = 5683,
};

static void node_srp_register_locked(otInstance *instance)
{
    const otSrpClientHostInfo *host = otSrpClientGetHostInfo(instance);
    otError err = OT_ERROR_NONE;
    if (host == NULL || host->mName == NULL || strcmp(host->mName, NODE_SRP_NAME) != 0) {
        err = otSrpClientSetHostName(instance, NODE_SRP_NAME);
    }
    if (err != OT_ERROR_NONE && err != OT_ERROR_ALREADY) {
        ESP_LOGE(TAG, "SRP SetHostName failed: %d", (int)err);
        return;
    }

    const otIp6Address *ml_eid = otThreadGetMeshLocalEid(instance);
    if (ml_eid == NULL) {
        ESP_LOGW(TAG, "SRP skipped: Mesh-Local EID not ready");
        return;
    }
    s_node_srp_ipv6 = *ml_eid;
    err = otSrpClientSetHostAddresses(instance, &s_node_srp_ipv6, 1);
    if (err != OT_ERROR_NONE) {
        ESP_LOGE(TAG, "SRP SetHostAddresses failed: %d", (int)err);
        return;
    }

    err = otSrpClientAddService(instance, &s_node_srp_service);
    if (err != OT_ERROR_NONE && err != OT_ERROR_ALREADY) {
        ESP_LOGE(TAG, "SRP AddService failed: %d", (int)err);
        return;
    }

    otSrpClientSetLeaseInterval(instance, 30);
    otSrpClientSetKeyLeaseInterval(instance, 45);
    otSrpClientEnableAutoStartMode(instance, NULL, NULL);
    ESP_LOGI(TAG, "SRP Registered: Host '%s', Service '%s' (port 5683)", NODE_SRP_NAME, NODE_SRP_TYPE);
}

static void sensor_announce_task(void *pvParameters)
{
    (void)pvParameters;
    for (int i = 0; !s_announce_acked && (i < 6 || (s_announce_pending && i < 30)); i++) {
        if (!s_was_attached || s_pairing_in_progress) break;
        if (i == 0) {
            vTaskDelay(pdMS_TO_TICKS(150));
            for (int wait_srp = 0; wait_srp < 2 && !s_pairing_in_progress && s_was_attached; wait_srp++) {
                bool has_gw = false;
                if (esp_openthread_lock_acquire(pdMS_TO_TICKS(100))) {
                    otInstance *inst = esp_openthread_get_instance();
                    otIp6Address tmp_gw;
                    has_gw = (inst != NULL && sensor_get_gateway_ip(inst, &tmp_gw));
                    esp_openthread_lock_release();
                }
                if (has_gw) break;
                vTaskDelay(pdMS_TO_TICKS(120));
            }
        } else {
            int waited_ms = 0;
            while (s_announce_in_flight && !s_announce_acked && waited_ms < 5000) {
                if (!s_was_attached || s_pairing_in_progress) break;
                vTaskDelay(pdMS_TO_TICKS(120));
                waited_ms += 120;
            }
            int interval_ms = (i <= 2 && !s_announce_pending) ? 800 : (s_announce_pending ? 1800 : 2200);
            for (int w = 0; w < interval_ms && !s_announce_acked; w += 200) {
                if (!s_was_attached || s_pairing_in_progress) break;
                vTaskDelay(pdMS_TO_TICKS(200));
            }
        }
        if (s_announce_acked || !s_was_attached || s_pairing_in_progress) break;
        if (esp_openthread_lock_acquire(pdMS_TO_TICKS(200))) {
            otInstance *inst = esp_openthread_get_instance();
            bool attached = (inst != NULL && otThreadGetDeviceRole(inst) >= OT_DEVICE_ROLE_CHILD);
            esp_openthread_lock_release();
            if (attached) {
                bool has_sample = false;
                float temp = 0.0f, hum = 0.0f;
                if (xSemaphoreTake(s_sensor_mutex, pdMS_TO_TICKS(100)) == pdTRUE) {
                    has_sample = s_sensor_data.has_valid_sample;
                    temp = s_sensor_data.temperature_c;
                    hum = s_sensor_data.humidity_pct;
                    xSemaphoreGive(s_sensor_mutex);
                }
                ESP_LOGI(TAG, ">>> Sending Sensor Boot/Pair Announcement (#%d, has_sample=%d, pending=%d) <<<",
                         i + 1, has_sample, (int)s_announce_pending);
                if (has_sample) {
                    sensor_send_report(temp, hum, true);
                } else {
                    sensor_send_heartbeat(true);
                }
            }
        }
    }
    s_announce_started = false;
    vTaskDelete(NULL);
}

static void ot_state_changed_cb(otChangedFlags flags, void *context)
{
    (void)context;
    if (flags & (OT_CHANGED_THREAD_ROLE | OT_CHANGED_THREAD_NETDATA |
                 OT_CHANGED_THREAD_PARTITION_ID)) {
        otInstance *instance = esp_openthread_get_instance();
        otDeviceRole role = otThreadGetDeviceRole(instance);
        ESP_LOGI(TAG, "Thread Role / NetData changed to: %s (%d, flags=0x%08lx)", otThreadDeviceRoleToString(role), role, (unsigned long)flags);
        if ((flags & (OT_CHANGED_THREAD_ROLE | OT_CHANGED_THREAD_PARTITION_ID)) &&
            role >= OT_DEVICE_ROLE_CHILD) {
            const otExtAddress *addr = otLinkGetExtendedAddress(instance);
            ESP_LOGI(TAG, "[THREAD_TOPOLOGY] ext_addr=%02x%02x%02x%02x%02x%02x%02x%02x partition=0x%08lx role=%s",
                     addr->m8[0], addr->m8[1], addr->m8[2], addr->m8[3],
                     addr->m8[4], addr->m8[5], addr->m8[6], addr->m8[7],
                     (unsigned long)otThreadGetPartitionId(instance), otThreadDeviceRoleToString(role));
        }

        if (role == OT_DEVICE_ROLE_CHILD || role == OT_DEVICE_ROLE_ROUTER || role == OT_DEVICE_ROLE_LEADER) {
            s_led_mode = LED_MODE_ON;
            node_srp_register_locked(instance);
            if (!s_pairing_in_progress && !s_was_attached && !s_announce_started) {
                s_was_attached = true;
                s_announce_started = true;
                s_announce_acked = false;
                s_announce_pending = false;
                s_announce_in_flight = false;
                if (xTaskCreate(sensor_announce_task, "sens_ann", 3072, NULL, 3, NULL) != pdPASS) {
                    s_announce_started = false;
                }
            } else if (!s_pairing_in_progress) {
                s_was_attached = true;
            }
        } else if (role == OT_DEVICE_ROLE_DETACHED || role == OT_DEVICE_ROLE_DISABLED) {
            s_was_attached = false;
            s_announce_started = false;
            s_announce_acked = false;
            s_announce_pending = false;
            s_announce_in_flight = false;
            if (!s_pairing_in_progress) {
                s_led_mode = LED_MODE_BLINK_SEARCHING;
            }
        }
    }
}

/* ========================================================================= */
/*  Pairing (BOOT Button 3s Long Press)                                      */
/* ========================================================================= */

static bool pair_check_restart_requested(int64_t *start_ms, uint32_t *attempt)
{
    if (!s_pair_restart_requested) {
        return false;
    }
    s_pair_restart_requested = false;
    *start_ms = esp_timer_get_time() / 1000;
    *attempt = 0;
    s_led_mode = LED_MODE_BLINK_PAIRING;
    return true;
}

static void pair_join_callback(otError result, void *context)
{
    (void)context;
    ESP_LOGI(TAG, "otJoinerCallback result: %d (%s)", (int)result, otThreadErrorToString(result));
    if (s_join_result_queue != NULL) {
        xQueueOverwrite(s_join_result_queue, &result);
    }
}

static volatile uint32_t s_leave_request_seq = 0;
static volatile uint32_t s_leave_ack_seq = 0;

static void local_leave_response(void *context, otMessage *message,
                                 const otMessageInfo *info, otError result)
{
    (void)info;
    if (result == OT_ERROR_NONE && message != NULL &&
        otCoapMessageGetCode(message) == OT_COAP_CODE_CHANGED) {
        s_leave_ack_seq = (uint32_t)(uintptr_t)context;
    }
}

static void sensor_notify_local_leave(void)
{
    if (!esp_openthread_lock_acquire(pdMS_TO_TICKS(150))) return;
    otInstance *instance = esp_openthread_get_instance();
    otIp6Address gateway_addr;
    if (instance == NULL || otThreadGetDeviceRole(instance) < OT_DEVICE_ROLE_CHILD) {
        esp_openthread_lock_release();
        return;
    }
    // Chủ động gỡ Host + Key-Lease trên SRP Server trước khi xóa khóa ECDSA trong NVS, tránh Name Conflict Error 6
    otSrpClientRemoveHostAndServices(instance, true, true);
    if (!sensor_get_gateway_ip(instance, &gateway_addr)) {
        esp_openthread_lock_release();
        vTaskDelay(pdMS_TO_TICKS(150));
        return;
    }
    const otExtAddress *joiner_id = otJoinerGetId(instance);
    otMessage *message = otCoapNewMessage(instance, NULL);
    otError error = OT_ERROR_NO_BUFS;
    uint32_t seq = ++s_leave_request_seq;
    s_leave_ack_seq = 0;
    if (message != NULL && joiner_id != NULL) {
        char payload[40];
        snprintf(payload, sizeof(payload), "sensor:leave|id=%02x%02x%02x%02x%02x%02x%02x%02x",
                 joiner_id->m8[0], joiner_id->m8[1], joiner_id->m8[2], joiner_id->m8[3],
                 joiner_id->m8[4], joiner_id->m8[5], joiner_id->m8[6], joiner_id->m8[7]);
        otCoapMessageInit(message, OT_COAP_TYPE_CONFIRMABLE, OT_COAP_CODE_POST);
        otCoapMessageGenerateToken(message, OT_COAP_DEFAULT_TOKEN_LENGTH);
        otCoapMessageAppendUriPathOptions(message, "report");
        otCoapMessageSetPayloadMarker(message);
        otMessageAppend(message, payload, strlen(payload));
        otMessageInfo info = {0};
        info.mPeerAddr = gateway_addr;
        info.mPeerPort = OT_DEFAULT_COAP_PORT;
        error = otCoapSendRequest(instance, message, &info, local_leave_response,
                                  (void *)(uintptr_t)seq);
    }
    if (error != OT_ERROR_NONE && message != NULL) otMessageFree(message);
    esp_openthread_lock_release();
    if (error != OT_ERROR_NONE) return;
    for (int i = 0; i < 40 && s_leave_ack_seq != seq; i++) {
        vTaskDelay(pdMS_TO_TICKS(50));
    }
    ESP_LOGI(TAG, "Local leave notice to Gateway acknowledged=%d", s_leave_ack_seq == seq);
}

static void pair_reset_and_join(void)
{
    if (s_pairing_in_progress) {
        return;
    }
    sensor_notify_local_leave();
    s_pairing_in_progress = true;
    s_pair_restart_requested = false;
    s_pair_abort_requested = false;

    ESP_LOGW(TAG, "=================================================");
    ESP_LOGW(TAG, ">>> BOOT HOLD 3s DETECTED! FACTORY RESET & PAIRING <<<");
    ESP_LOGW(TAG, "=================================================");

    if (!esp_openthread_lock_acquire(portMAX_DELAY)) {
        ESP_LOGE(TAG, "Failed to acquire OpenThread lock for reset");
        s_pairing_in_progress = false;
        return;
    }

    otInstance *instance = esp_openthread_get_instance();
    if (instance == NULL) {
        esp_openthread_lock_release();
        s_pairing_in_progress = false;
        return;
    }

    // 1. Dung mang cu, don SRP va xoa toan bo dataset luu trong NVS
    otJoinerStop(instance);
    otSrpClientDisableAutoStartMode(instance);
    otSrpClientClearHostAndServices(instance);
    otThreadSetEnabled(instance, false);
    otIp6SetEnabled(instance, false);
    otInstanceErasePersistentInfo(instance);
    ESP_LOGI(TAG, "Persistent info erased. Node is fresh.");

    // 2. Bat IPv6
    otIp6SetEnabled(instance, true);
    esp_openthread_lock_release();

    gateway_addr_clear_nvs();
    s_was_attached = false;
    s_announce_started = false;
    s_announce_in_flight = false;
    s_announce_acked = false;
    s_announce_pending = false;

    // 3. Chuyen LED sang che do chop tat nhanh 150ms
    s_led_mode = LED_MODE_BLINK_PAIRING;
    ESP_LOGI(TAG, "Joiner started with PSKd: %s (Window: 60s)...", NODE_JOINER_PSKD);

    // 4. Vong lap Joiner lien tuc trong toan bo cua so 60 giay (tu dong thu lai neu Commissioner chua mo)
    int64_t start_ms = esp_timer_get_time() / 1000;
    bool join_success = false;
    uint32_t attempt = 0;

    while ((esp_timer_get_time() / 1000 - start_ms) < 60000) {
        if (s_pair_abort_requested) {
            break;
        }
        if (pair_check_restart_requested(&start_ms, &attempt)) {
            continue;
        }

        attempt++;
        if (s_join_result_queue != NULL) {
            xQueueReset(s_join_result_queue);
        }

        if (!esp_openthread_lock_acquire(portMAX_DELAY)) {
            break;
        }
        otJoinerStop(instance);
        otError err = otJoinerStart(instance, NODE_JOINER_PSKD, NULL,
                                    NODE_VENDOR_NAME, NODE_VENDOR_MODEL, NODE_VENDOR_SW,
                                    NULL, pair_join_callback, NULL);
        esp_openthread_lock_release();

        if (err != OT_ERROR_NONE && err != OT_ERROR_BUSY) {
            ESP_LOGE(TAG, "otJoinerStart failed: %d", (int)err);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }

        ESP_LOGI(TAG, "Joiner scan attempt #%lu started (elapsed: %lld s / 60s)...",
                 (unsigned long)attempt, (esp_timer_get_time() / 1000 - start_ms) / 1000);

        otError join_result = OT_ERROR_GENERIC;
        // Let OpenThread try every discovered Joiner Router before restarting.
        int64_t remaining_ms = 60000 - (esp_timer_get_time() / 1000 - start_ms);
        BaseType_t recv = (remaining_ms > 0)
            ? xQueueReceive(s_join_result_queue, &join_result, pdMS_TO_TICKS((uint32_t)remaining_ms))
            : pdFALSE;

        if (s_pair_abort_requested) {
            break;
        }
        if (pair_check_restart_requested(&start_ms, &attempt)) {
            continue;
        }

        if (recv == pdTRUE && join_result == OT_ERROR_NONE) {
            join_success = true;
            ESP_LOGI(TAG, ">>> JOINER SUCCESS on attempt #%lu! <<<", (unsigned long)attempt);
            break;
        }

        if (recv != pdTRUE) {
            ESP_LOGW(TAG, "Joiner window expired while waiting for OpenThread result");
            break;
        }

        ESP_LOGI(TAG, "Joiner scan attempt #%lu ended with result=%d (recv=%d). Retrying within 60s window...",
                 (unsigned long)attempt, (int)join_result, (int)recv);

        vTaskDelay(pdMS_TO_TICKS(500));
    }

    if (join_success && !s_pair_abort_requested) {
        ESP_LOGI(TAG, ">>> PAIR SUCCESS! Joined Thread network. Enabling Thread... <<<");
        // Hạ cờ s_pairing_in_progress TRƯỚC khi bật Thread để ot_state_changed_cb chắc chắn khởi chạy sensor_announce_task ngay lập tức!
        s_pairing_in_progress = false;
        if (esp_openthread_lock_acquire(portMAX_DELAY)) {
            otThreadSetEnabled(instance, true);
            esp_openthread_lock_release();
        }
        s_led_mode = LED_MODE_BLINK_SEARCHING;
    } else {
        ESP_LOGW(TAG, ">>> PAIR TIMEOUT/ABORTED: no Commissioner joined <<<");
        if (esp_openthread_lock_acquire(portMAX_DELAY)) {
            otJoinerStop(instance);
            esp_openthread_lock_release();
        }
        s_led_mode = LED_MODE_BLINK_SEARCHING;
        s_pairing_in_progress = false;
    }
    if (s_pair_restart_requested && !s_pair_abort_requested) {
        s_pair_restart_requested = false;
        if (s_pair_task_handle != NULL) {
            xTaskNotify(s_pair_task_handle, PAIR_EVT_START, eSetBits);
        }
    }
}

static void pair_unpair_clean(void)
{
    if (esp_openthread_lock_acquire(pdMS_TO_TICKS(150))) {
        otInstance *instance = esp_openthread_get_instance();
        if (instance != NULL && otThreadGetDeviceRole(instance) >= OT_DEVICE_ROLE_CHILD) {
            otSrpClientRemoveHostAndServices(instance, true, true);
        }
        esp_openthread_lock_release();
    }
    // Chờ gói CoAP ACK + SRP Remove truyền xong qua radio trước khi tắt Thread
    vTaskDelay(pdMS_TO_TICKS(300));

    if (esp_openthread_lock_acquire(portMAX_DELAY)) {
        otInstance *instance = esp_openthread_get_instance();
        if (instance != NULL) {
            otJoinerStop(instance);
            otSrpClientDisableAutoStartMode(instance);
            otSrpClientClearHostAndServices(instance);
            otThreadSetEnabled(instance, false);
            otIp6SetEnabled(instance, false);
            otInstanceErasePersistentInfo(instance);
        }
        esp_openthread_lock_release();
    }

    gateway_addr_clear_nvs();
    s_was_attached = false;
    s_announce_started = false;
    s_announce_in_flight = false;
    s_announce_acked = false;
    s_announce_pending = false;
    s_pair_abort_requested = false;
    s_pair_restart_requested = false;
    s_led_mode = LED_MODE_BLINK_SEARCHING;
    ESP_LOGW(TAG, ">>> CLEAN UNPAIR COMPLETE: Thread dataset erased without reboot <<<");
}

static void pair_worker_task(void *arg)
{
    (void)arg;
    uint32_t bits = 0;
    for (;;) {
        if (xTaskNotifyWait(0, 0xFFFFFFFF, &bits, portMAX_DELAY) == pdTRUE) {
            if (bits & PAIR_EVT_UNPAIR) {
                pair_unpair_clean();
            } else if ((bits & PAIR_EVT_START) && !(bits & PAIR_EVT_UNPAIR)) {
                pair_reset_and_join();
            }
        }
    }
}

static void pair_button_task(void *arg)
{
    (void)arg;
    int64_t press_start_us = -1;
    bool triggered = false;

    for (;;) {
        if (gpio_get_level(PAIR_BUTTON_GPIO) == 0) {
            int64_t now = esp_timer_get_time();
            if (press_start_us < 0) {
                press_start_us = now;
            } else if (!triggered && (now - press_start_us >= PAIR_HOLD_US)) {
                triggered = true;
                if (s_pairing_in_progress) {
                    s_pair_restart_requested = true;
                    if (s_join_result_queue != NULL) {
                        otError abort_err = OT_ERROR_ABORT;
                        xQueueOverwrite(s_join_result_queue, &abort_err);
                    }
                } else if (s_pair_task_handle != NULL) {
                    xTaskNotify(s_pair_task_handle, PAIR_EVT_START, eSetBits);
                }
            }
        } else {
            press_start_us = -1;
            triggered = false;
        }
        vTaskDelay(pdMS_TO_TICKS(20));
    }
}

static void pair_button_start(void)
{
    s_join_result_queue = xQueueCreate(1, sizeof(otError));
    const gpio_config_t cfg = {
        .pin_bit_mask = (1ULL << PAIR_BUTTON_GPIO),
        .mode         = GPIO_MODE_INPUT,
        .pull_up_en   = GPIO_PULLUP_ENABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_DISABLE,
    };
    gpio_config(&cfg);
    xTaskCreate(pair_worker_task, "pair_worker", 4096, NULL, 4, &s_pair_task_handle);
    xTaskCreate(pair_button_task, "pair_btn", 4096, NULL, 4, NULL);
}

/* ========================================================================= */
/*  OpenThread Task Worker & Netif                                           */
/* ========================================================================= */

static esp_netif_t *init_openthread_netif(const esp_openthread_platform_config_t *config)
{
    esp_netif_config_t cfg = ESP_NETIF_DEFAULT_OPENTHREAD();
    esp_netif_t *netif = esp_netif_new(&cfg);
    assert(netif != NULL);
    ESP_ERROR_CHECK(esp_netif_attach(netif, esp_openthread_netif_glue_init(config)));
    return netif;
}

static void ot_task_worker(void *aContext)
{
    (void)aContext;
    esp_openthread_platform_config_t config = {
        .radio_config = ESP_OPENTHREAD_DEFAULT_RADIO_CONFIG(),
        .host_config  = ESP_OPENTHREAD_DEFAULT_HOST_CONFIG(),
        .port_config  = ESP_OPENTHREAD_DEFAULT_PORT_CONFIG(),
    };

    ESP_ERROR_CHECK(esp_openthread_init(&config));

    esp_netif_t *openthread_netif = init_openthread_netif(&config);
    esp_netif_set_default_netif(openthread_netif);

    esp_openthread_lock_acquire(portMAX_DELAY);
    otInstance *instance = esp_openthread_get_instance();
    coap_server_init();
    otThreadSetLocalLeaderWeight(instance, 0); // Không bao giờ tự phong Leader gây phân mảnh mạng
    otSetStateChangedCallback(instance, ot_state_changed_cb, NULL);

    if (otDatasetIsCommissioned(instance)) {
        ESP_LOGI(TAG, "Saved Thread network found in NVS -> Auto-reconnecting...");
        otIp6SetEnabled(instance, true);
        otThreadSetEnabled(instance, true);
    } else {
        ESP_LOGW(TAG, "No Thread network in NVS -> Hold BOOT for 3s to Pair with Gateway.");
    }
    esp_openthread_lock_release();

    s_ot_ready = true;
    pair_button_start();
    xTaskCreate(sensor_heartbeat_task, "sensor_hb", 3072, NULL, 2, NULL);

    ESP_LOGI(TAG, "=================================================");
    ESP_LOGI(TAG, "  NODE SENSOR (ESP32-C6) READY!");
    ESP_LOGI(TAG, "  DHT11 GPIO: %d | LED GPIO: %d | BOOT: %d", DHT_GPIO, STATUS_LED_GPIO, PAIR_BUTTON_GPIO);
    ESP_LOGI(TAG, "  PSKd: %s | SRP Host: %s", NODE_JOINER_PSKD, NODE_SRP_NAME);
    ESP_LOGI(TAG, "=================================================");

    // Run OpenThread main loop (blocks indefinitely)
    esp_openthread_launch_mainloop();

    // Clean up if it ever exits
    esp_openthread_netif_glue_deinit();
    esp_netif_destroy(openthread_netif);
    vTaskDelete(NULL);
}

/* ========================================================================= */
/*  app_main                                                                 */
/* ========================================================================= */

void app_main(void)
{
    esp_vfs_eventfd_config_t eventfd_config = {
        .max_fds = 3,
    };

    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_vfs_eventfd_register(&eventfd_config));

    status_led_init();
    s_has_gateway_addr = gateway_addr_load_nvs(&s_gateway_addr);
    xTaskCreate(status_led_task, "status_led", 2048, NULL, 2, NULL);

    s_sensor_mutex = xSemaphoreCreateMutex();
    assert(s_sensor_mutex != NULL);
    xTaskCreate(sensor_sampling_task, "sensor_task", 4096, NULL, 3, NULL);

    xTaskCreate(ot_task_worker, "ot_worker", 10240, NULL, 5, NULL);
}
