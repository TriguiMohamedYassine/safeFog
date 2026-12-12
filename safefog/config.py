import os


def number(name, default):
    return type(default)(os.getenv(name, default))


WINDOW = number("CONTEXT_WINDOW", 10.0)
INTERVAL = number("CONTEXT_INTERVAL", 2.0)
MIN_SAMPLES = number("MIN_SAMPLES", 4)
MAX_GAP = number("MAX_GAP", 2.5)
MAX_AGE = number("CONTEXT_MAX_AGE", 5.0)
MAX_SKEW = number("CONTEXT_MAX_SKEW", 3.0)
MIN_OVERLAP = number("CONTEXT_MIN_OVERLAP", 2.0)
MIN_QUALITY = number("MIN_QUALITY", 0.70)
MIN_COMPLETENESS = number("MIN_COMPLETENESS", 0.6)
THRESHOLD = number("FUSION_THRESHOLD", 0.70)
VERSION = os.getenv("CONFIGURATION_VERSION", "safefog-1")
LIMITS = {
    "thermal": number("LOCAL_THERMAL_C", 42.0),
    "proximity": number("LOCAL_DISTANCE_M", 0.50),
    "gas": number("LOCAL_GAS", 0.82),
    "smoke": number("LOCAL_SMOKE", 0.80),
    "heat": number("LOCAL_AMBIENT_C", 45.0),
    "impact": number("LOCAL_IMPACT_MS2", 24.0),
    "rotation": number("LOCAL_ROTATION_RAD_S", 3.0),
}
WORKER_UNITS = "m/s²,rad/s,°C,m,%"
ENV_UNITS = "index[0,1],°C,%"

