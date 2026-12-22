"""Cities and risk rules. Thresholds marked ASSUMPTION need sign-off from a site-safety expert."""

# name: (latitude, longitude)
CITIES = {
    "Riyadh": (24.71, 46.68),
    "Jeddah": (21.49, 39.19),
    "Dammam": (26.43, 50.10),
    "Madinah": (24.47, 39.61),
    "Abha": (18.22, 42.50),
}

VARIABLES = ["temperature_2m", "relative_humidity_2m", "wind_gusts_10m", "visibility"]
EXPECTED_UNITS = {"temperature_2m": "°C", "relative_humidity_2m": "%",
                  "wind_gusts_10m": "km/h", "visibility": "m"}

# Physically plausible limits. Values outside go to Quarantine.
VALID_RANGE = {
    "temperature_2m": (-20, 60),
    "relative_humidity_2m": (0, 100),
    "wind_gusts_10m": (0, 250),
    "visibility": (0, 100_000),
}

# Heat index in °C: the US National Weather Service "danger" and "extreme danger" bands.
HEAT_CAUTION, HEAT_STOP = 41, 54
# Gusts in km/h. ASSUMPTION: the real limit depends on the crane or scaffold.
GUST_CAUTION, GUST_STOP = 36, 50
# Visibility in metres. ASSUMPTION.
VISIBILITY_CAUTION, VISIBILITY_STOP = 1000, 200

# Saudi midday outdoor-work ban: 15 June to 15 September, 12:00 to 15:00 local time (MMdd).
BAN_START, BAN_END, BAN_HOURS = "0615", "0915", (12, 15)

LOCAL_TZ = "Asia/Riyadh"
WORKDAY_HOURS = (6, 18)  # local time, end excluded
