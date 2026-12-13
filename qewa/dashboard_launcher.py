"""Start the Streamlit UI: `uv run qewa-dashboard`."""

from __future__ import annotations

import sys
from pathlib import Path

from streamlit.web import cli as streamlit_cli


def main() -> None:
    dashboard = Path(__file__).with_name("dashboard.py")
    sys.argv = ["streamlit", "run", str(dashboard), "--server.headless", "true", "--browser.gatherUsageStats", "false"]
    sys.exit(streamlit_cli.main())


if __name__ == "__main__":
    main()
