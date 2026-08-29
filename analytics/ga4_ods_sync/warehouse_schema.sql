CREATE OR REPLACE VIEW dwd.ga4_ads_click
SQL SECURITY DEFINER AS
SELECT
    event_id,
    event_date,
    event_timestamp,
    event_name,
    platform,
    ga_session_id,
    engagement_time_msec,
    session_engaged,
    firebase_screen,
    firebase_screen_class,
    ad_id,
    ad_id AS ad_unit,
    ad_url,
    user_id,
    user_pseudo_id,
    device_mobile_brand_name,
    device_mobile_model_name,
    device_operating_system,
    device_operating_system_version,
    device_language,
    geo_country,
    geo_region,
    geo_city,
    app_id,
    app_version,
    event_params_json,
    synced_at
FROM ods.ga4_events
WHERE event_name = 'ads_click';

CREATE OR REPLACE VIEW dws.ga4_ads_click_daily
SQL SECURITY DEFINER AS
SELECT
    event_date,
    app_id,
    platform,
    ad_id,
    geo_country,
    count() AS click_count,
    uniqExact(user_pseudo_id) AS user_count,
    uniqExact(ga_session_id) AS session_count,
    sum(engagement_time_msec) AS engagement_time_msec
FROM dwd.ga4_ads_click
GROUP BY event_date, app_id, platform, ad_id, geo_country;

CREATE OR REPLACE VIEW ads.ga4_ads_click
SQL SECURITY DEFINER AS
SELECT *
FROM dwd.ga4_ads_click;

CREATE OR REPLACE VIEW ads.ga4_ads_click_daily
SQL SECURITY DEFINER AS
SELECT *
FROM dws.ga4_ads_click_daily;
