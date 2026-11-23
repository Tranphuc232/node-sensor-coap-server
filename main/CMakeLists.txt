idf_component_register(SRCS "node_sensor_main.c"
                       PRIV_REQUIRES openthread esp_netif esp_event nvs_flash vfs esp_driver_gpio driver esp_timer esp-idf-lib__dht
                       INCLUDE_DIRS ".")
