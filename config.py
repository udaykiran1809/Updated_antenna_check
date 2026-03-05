from datetime import timedelta

# Which antennas you care about
EXPECTED_ANTENNAS = [1, 2, 3, 4]

# Default seconds per single/dual test
PER_ANT_SECONDS = 30

# Per-antenna default thresholds (reads/sec)
THRESHOLDS = {
    1: 100.0,
    2: 100.0,
    3: 100.0,
    4: 100.0,
}

# Timezone handling
LOCAL_TZ = "America/Chicago"   # shown in the UI title
FEEDS_ARE_UTC = True           # set True if Influx returns UTC timestamps

