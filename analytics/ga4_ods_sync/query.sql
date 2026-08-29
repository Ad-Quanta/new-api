SELECT
    TO_HEX(
        MD5(
            CONCAT(
                IFNULL(e.stream_id, ''),
                '|',
                IFNULL(e.user_pseudo_id, ''),
                '|',
                CAST(e.event_timestamp AS STRING),
                '|',
                e.event_name,
                '|',
                IFNULL(CAST(e.event_bundle_sequence_id AS STRING), ''),
                '|',
                IFNULL(CAST(e.batch_event_index AS STRING), '')
            )
        )
    ) AS event_id,
    PARSE_DATE('%Y%m%d', e.event_date) AS event_date,
    TIMESTAMP_MICROS(e.event_timestamp) AS event_timestamp,
    e.event_name,
    e.platform,
    e.event_params,
    e.user_id,
    e.user_pseudo_id,
    IF(
        e.user_first_touch_timestamp IS NULL,
        NULL,
        TIMESTAMP_MICROS(e.user_first_touch_timestamp)
    ) AS user_first_touch_timestamp,
    e.user_properties,
    e.device.mobile_brand_name AS device_mobile_brand_name,
    e.device.mobile_model_name AS device_mobile_model_name,
    e.device.operating_system AS device_operating_system,
    e.device.operating_system_version AS device_operating_system_version,
    e.device.language AS device_language,
    e.geo.country AS geo_country,
    e.geo.region AS geo_region,
    e.geo.city AS geo_city,
    e.app_info.id AS app_id,
    e.app_info.version AS app_version
FROM `{project_id}.{dataset_id}.events_*` AS e
WHERE _TABLE_SUFFIX = @table_suffix
  AND e.event_name IN UNNEST(@event_names)
