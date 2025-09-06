from airflow.decorators import dag, task 
from airflow.sdk.definitions.asset import Asset
from pendulum import datetime
import json
@dag(    
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    doc_md=__doc__,
    default_args={"owner": "Astro", "retries": 3},
    tags=["example"],
)
def write_json_internal():
    @task(
        # Define a dataset outlet for the task. This can be used to schedule downstream DAGs when this task has run.
        outlets=[Asset("current_astronauts")]
    )  # Define that this task updates the `current_astronauts` Dataset
    def print_json(**context): 
        full_element= {       
        "eid": "7EB088AE-613D-4B3E-A8DB-206B2AC3DC4F",
        "edge": {
        "name": "fresnel",
        "namespace": "",
        "fields": {
            "referer": "",
            "geo_location": {
            "country_code": "NG",
            "country": "Nigeria",
            "metro_code": "0",
            "city": "Port Harcourt",
            "isp_info": {
                "isp_name": "MTN NIGERIA Communication limited",
                "isp_num": 29465
            },
            "timezone": "Africa/Lagos",
            "area_code": "",
            "continent_code": "AF",
            "country_code3": "",
            "location": {
                "lon": 7.0085,
                "lat": 4.7731
            },
            "region": "RI",
            "postal_code": ""
            },
            "origin": "https://vimeo.com",
            "client_ip": "102.90.82.67",
            "user_agent": {
            "pretty": "Mobile Safari UI/WKWebView, iOS 17.5.1, iPhone",
            "os": {
                "family": "iOS",
                "version": {
                "patch": "1",
                "full_minor": "17.5",
                "major": "17",
                "minor": "5",
                "full_patch": "17.5.1",
                "patchminor": "",
                "full": "17.5.1"
                }
            },
            "raw": "Vimeo/11.12.0 iOS/17.5.1 iPhone; iPhone11,8",
            "family": "Mobile Safari UI/WKWebView",
            "version": {
                "patch": "",
                "full_minor": "",
                "major": "",
                "minor": "",
                "full_patch": "",
                "patchminor": "",
                "full": ""
            },
            "device": "iPhone"
            }
        },
        "version": 4,
        "ts_ms": 1749459360423
        },
        "tracker": {
        "name": "bigpicture-client-ios",
        "version": "1.3.0"
        },
        "created_at": 1749459360158,
        "global": {
        "name": "vimeo.mobile_global",
        "namespace": "",
        "fields": {
            "application": {
            "application_permissions": [
                "camera_enabled",
                "medialibrary_disabled",
                "microphone_enabled",
                "notifications_enabled",
                "dataprivacy_disabled"
            ],
            "in_background": false,
            "product": "vimeo",
            "session_started_at": 1749459284,
            "device_id": "3B81BA11-8F29-412A-B00C-C98B77A2D20F",
            "application": "vimeo",
            "session_id": 1,
            "build_number": "250530.120257.0",
            "version": {
                "patch": "0",
                "minor": "12",
                "major": "11",
                "full": "11.12.0"
            }
            },
            "user": {
            "create_guest_user_id": null,
            "is_mod": false,
            "create_is_guest": false,
            "teams": [
                {
                "team_id": 241923655,
                "team_role": "Owner"
                }
            ],
            "user_id": 241923655,
            "flags": [
                "ios_abtest_validation_flag: default",
                "v_ios_enterprise_domain: false",
                "v_ios_generate_ai_script: true",
                "v_ios_article17: null",
                "ios_autoplay_enabled: null",
                "ios_test_lohp_focus_on_watch: false",
                "ios_is_new_watch_enabled: null",
                "ios_is_new_feed_enabled: null"
            ],
            "subscription_type": "basic",
            "is_free_trial": true
            },
            "platform": {
            "device_model": "iPhone",
            "device_timezone": "GMT+01:00",
            "screen": {
                "size": "896.0x414.0",
                "width": 414,
                "dpi": 2,
                "height": 896
            },
            "device_currency": "NGN",
            "device_type": "phone",
            "device_text_direction": "LTR",
            "platform": "ios",
            "advertiser_id": "00000000-0000-0000-0000-000000000000",
            "network": "CELLULAR",
            "device_text_size": "Large Bold",
            "dark_mode": true,
            "device_orientation": "portrait",
            "device_model_id": "iPhone11,8",
            "device_language": "en"
            }
        },
        "version": 9,
        "ts_ms": 1749459360158
        },
        "contexts": null,
        "event": {
        "name": "click_to_select_orientation",
        "namespace": "",
        "extraNullFields": false,
        "fields": {
            "client_timestamp": "2025-06-09 09:56:00",
            "event_type":"watch_tutorial",
            "in_background": false,
            "product": "vimeo",
            "debug_mode": false,
            "device_id": "45FF82DC-F176-4162-88F6-56D1937A6E00",
            "is_guest": false,
            "clients_session_start_ts": null,
            "session_id": null,
            "platform": "ios",
            "vsid": null,
            "path": null,
            "client_ver": "11.12.0",
            "selection": "portrait",
            "user_id": "241923655",
            "location": "camera",
            "user_package_type": "basic",
            "lang": "en",
            "third_party_integration": null,
            "flow": null
        },
        "version": 3,
        "ts_ms": 1749459360158
        }
        }
        for i in range(10):
            with open('example.json', 'a') as f:
                f.write('\n')
                json.dump(full_element, f)
                f.close()
            context['it'].xcom_push(key="element",value=full_element)
    print_json()
    @task
    def test():
        print("revisando")
    test()         
    print_json()
write_json_internal()