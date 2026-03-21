"""
notifications/alerting.py — Anomaly detection and alerting for REHAT Command Center.

Detects occupancy and ADR deviations from historical trends and sends Telegram alerts.
Guards against false positives on new properties (< 14 days of data).
Deduplicates via anomaly_alerts table UNIQUE(property_id, alert_type, alert_date).
"""

from dataclasses import dataclass
from datetime import date, timedelta
import logging
import os

OCC_LOW_PCT = 20
OCC_HIGH_PCT = 90
ADR_DEVIATION_PCT = 30

log = logging.getLogger(__name__)


@dataclass
class AnomalyAlert:
    property_id: str
    alert_type: str
    value: float
    threshold: float
    alert_date: date


def detect_anomalies(conn, prop_id: str, report_date: date) -> list:
    """
    Detect occupancy and ADR anomalies for a property.

    Guards:
    - Returns [] if < 14 rows in daily_snapshot (new property, insufficient history)
    - Returns [] if no snapshot row for report_date - 1 (yesterday not yet ingested)

    Thresholds (fixed):
    - OCC_LOW_PCT=20: occupancy_pct below 20% → low occupancy alert
    - OCC_HIGH_PCT=90: occupancy_pct above 90% → high occupancy alert
    - ADR_DEVIATION_PCT=30: ADR deviates > 30% from 28-day trailing average → ADR alert
    """
    yesterday = report_date - timedelta(days=1)
    thirty_days_ago = report_date - timedelta(days=30)

    # Guard: check if yesterday's snapshot exists
    snap = conn.execute(
        "SELECT occupancy_pct, adr FROM daily_snapshot WHERE property_id=? AND date=?",
        (prop_id, str(yesterday))
    ).fetchone()
    if snap is None:
        return []

    # Guard: need >= 14 rows for meaningful anomaly detection
    count = conn.execute(
        "SELECT COUNT(*) FROM daily_snapshot WHERE property_id=? AND date BETWEEN ? AND ?",
        (prop_id, str(thirty_days_ago), str(yesterday))
    ).fetchone()[0]
    if count < 14:
        return []

    alerts = []
    occ = snap["occupancy_pct"] or 0.0
    adr = snap["adr"] or 0.0

    # Occupancy low
    if occ < OCC_LOW_PCT:
        alerts.append(AnomalyAlert(
            property_id=prop_id,
            alert_type="occ_low",
            value=occ,
            threshold=OCC_LOW_PCT,
            alert_date=yesterday,
        ))
    # Occupancy high
    if occ > OCC_HIGH_PCT:
        alerts.append(AnomalyAlert(
            property_id=prop_id,
            alert_type="occ_high",
            value=occ,
            threshold=OCC_HIGH_PCT,
            alert_date=yesterday,
        ))
    # ADR deviation vs 28-day trailing average
    adr_rows = conn.execute(
        """
        SELECT AVG(adr) as avg_adr FROM daily_snapshot
        WHERE property_id=? AND date BETWEEN ? AND ? AND adr > 0
        """,
        (prop_id, str(report_date - timedelta(days=28)), str(yesterday))
    ).fetchone()
    avg_adr = adr_rows["avg_adr"] if adr_rows and adr_rows["avg_adr"] else None
    if avg_adr and avg_adr > 0 and adr > 0:
        deviation_pct = abs(adr - avg_adr) / avg_adr * 100
        if deviation_pct > ADR_DEVIATION_PCT:
            alerts.append(AnomalyAlert(
                property_id=prop_id,
                alert_type="adr_deviation",
                value=adr,
                threshold=avg_adr,
                alert_date=yesterday,
            ))

    return alerts


def send_anomaly_alerts():
    """
    Detect and send anomaly alerts for all owner+GM notification rows.
    Deduplicates via INSERT OR IGNORE on anomaly_alerts UNIQUE constraint.
    """
    from db import get_connection, log_ingest
    from notifications.telegram_client import send_message

    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    if not token:
        log.warning("TELEGRAM_BOT_TOKEN not set — skipping anomaly alerts")
        return

    conn = get_connection()
    rows = conn.execute(
        "SELECT DISTINCT property_id FROM notifications WHERE audience IN ('owner','gm') AND enabled=1"
    ).fetchall()

    from datetime import date as date_cls
    today = date_cls.today()

    for row in rows:
        prop_id = row["property_id"]
        try:
            alerts = detect_anomalies(conn, prop_id, today)
            for alert in alerts:
                # Attempt to record — UNIQUE constraint prevents duplicates
                result = conn.execute(
                    """
                    INSERT OR IGNORE INTO anomaly_alerts
                        (property_id, alert_type, alert_date, value, threshold, sent_at)
                    VALUES (?, ?, ?, ?, ?, datetime('now'))
                    """,
                    (prop_id, alert.alert_type, str(alert.alert_date), alert.value, alert.threshold)
                )
                conn.commit()
                if result.rowcount == 0:
                    log.info("Anomaly %s for %s on %s already sent — skipping", alert.alert_type, prop_id, alert.alert_date)
                    continue

                # Send to all enabled recipients for this property
                recipients = conn.execute(
                    "SELECT chat_id FROM notifications WHERE property_id=? AND audience IN ('owner','gm') AND enabled=1",
                    (prop_id,)
                ).fetchall()

                msg = _format_anomaly_message(alert)
                for recipient in recipients:
                    try:
                        send_message(token, recipient["chat_id"], msg)
                    except Exception as e:
                        log.error("Failed to send anomaly alert to %s: %s", recipient["chat_id"], e)

                log_ingest(prop_id, "anomaly_alert", str(alert.alert_date), str(alert.alert_date),
                           "ok", 1, None, None)
        except Exception as e:
            log.error("Error processing anomaly alerts for %s: %s", prop_id, e)

    conn.close()


def _format_anomaly_message(alert: AnomalyAlert) -> str:
    """Format an anomaly alert as a Telegram message."""
    type_labels = {
        "occ_low": "⚠️ Low Occupancy Alert",
        "occ_high": "📈 High Occupancy Alert",
        "adr_deviation": "💰 ADR Deviation Alert",
    }
    label = type_labels.get(alert.alert_type, "⚠️ Anomaly Alert")

    if alert.alert_type == "occ_low":
        detail = f"Occupancy was *{alert.value:.1f}%* (threshold: below {alert.threshold:.0f}%)"
    elif alert.alert_type == "occ_high":
        detail = f"Occupancy was *{alert.value:.1f}%* (threshold: above {alert.threshold:.0f}%)"
    else:  # adr_deviation
        detail = f"ADR was *{alert.value:,.0f}* vs 28-day avg {alert.threshold:,.0f} (>30% deviation)"

    return (
        f"{label}\n"
        f"Property: `{alert.property_id}`\n"
        f"Date: {alert.alert_date}\n"
        f"{detail}"
    )
