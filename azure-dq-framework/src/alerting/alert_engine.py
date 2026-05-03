"""
Alert Engine
=============
Generates and routes DQ alerts when dimension scores drop below thresholds.
In production, alerts are routed to:
  - Azure Monitor / Log Analytics
  - Email / Teams notification via Azure Logic Apps
  - Azure Cosmos DB alert log (Data Hub)

This module handles alert formatting, severity classification,
and console/log output for local and Databricks environments.
"""

import logging
from datetime import datetime
from typing import List, Dict

logger = logging.getLogger(__name__)


class AlertEngine:
    """
    Processes DQ alerts from the DQ Engine report and routes them
    to configured channels (log, console, or external systems).
    """

    SEVERITY_ICONS = {
        "CRITICAL": "🔴",
        "WARNING":  "🟡",
        "INFO":     "🔵",
    }

    def process(self, alerts: List[Dict]) -> None:
        """
        Process a list of alert dicts from a DQ Engine report.

        Args:
            alerts: List of alert dicts, each containing:
                    { dimension, score, threshold, severity, message }
        """
        if not alerts:
            return

        ts = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

        for alert in alerts:
            severity = alert.get("severity", "INFO")
            message  = alert.get("message", "")
            dim      = alert.get("dimension", "unknown")
            score    = alert.get("score", 0)
            threshold = alert.get("threshold", 0)
            icon     = self.SEVERITY_ICONS.get(severity, "⚪")

            # Log the alert
            log_msg = (
                f"[ALERT] {severity} | dimension={dim} | "
                f"score={score}% | threshold={threshold}% | {message}"
            )
            if severity == "CRITICAL":
                logger.critical(log_msg)
            elif severity == "WARNING":
                logger.warning(log_msg)
            else:
                logger.info(log_msg)

            # In production: send to Azure Monitor, Logic Apps, Teams webhook, etc.
            self._route_to_channel(alert, ts)

    def _route_to_channel(self, alert: Dict, timestamp: str) -> None:
        """
        Route alert to external channel.
        Extend this method to integrate with Azure Monitor, Teams, email, etc.

        Example production integration:
            requests.post(
                os.getenv("TEAMS_WEBHOOK_URL"),
                json={"text": f"[DQ ALERT] {alert['message']}"}
            )
        """
        # Console output for local / Databricks notebook environments
        severity = alert.get("severity", "INFO")
        icon     = self.SEVERITY_ICONS.get(severity, "⚪")
        print(
            f"  {icon} [{timestamp}] DQ ALERT | "
            f"{alert.get('dimension','').upper()} | "
            f"{alert.get('score')}% < threshold {alert.get('threshold')}% | "
            f"{severity}"
        )
