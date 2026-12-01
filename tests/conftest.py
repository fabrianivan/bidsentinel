import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "dashboard"))

# Tests must never talk to a real cluster, whatever the developer's .env says.
os.environ["FEEDBACK_LOOP"] = "off"
os.environ["BIDSENTINEL_LOCALE"] = "en"  # tests assert the default world; .env must not change it
os.environ["RUP_DATA"] = ""
