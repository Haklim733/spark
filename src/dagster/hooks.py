from dagster import (
    failure_hook,
    HookContext,
    get_dagster_logger,
)
import os
import requests
from datetime import datetime


@failure_hook
def slack_failure_notification(context: HookContext):
    """Send Slack notification when a job fails"""
    logger = get_dagster_logger()

    # Basic Slack message for job failure
    message = f"""
        🚨 *Dagster Job Failed* 🚨

        **Job:** `{context.job_name}`
        **Run ID:** `{context.run_id}`
        **Time:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

        Check the Dagster UI for details: <http://localhost:3000/runs/{context.run_id}|View Run>
        """.strip()

    # Get Slack webhook URL from environment
    slack_webhook_url = os.getenv("SLACK_WEBHOOK_URL")

    if not slack_webhook_url:
        logger.warning("SLACK_WEBHOOK_URL not set - skipping Slack notification")
        return

    try:
        payload = {
            "text": message,
            "username": "Dagster",
            "icon_emoji": ":warning:",
        }

        response = requests.post(slack_webhook_url, json=payload, timeout=10)

        if response.status_code == 200:
            logger.info(
                f"✅ Slack notification sent for failed job: {context.job_name}"
            )
        else:
            logger.error(
                f"❌ Failed to send Slack notification: {response.status_code}"
            )

    except Exception as e:
        logger.error(f"❌ Error sending Slack notification: {str(e)}")


# Export the hook for use in job definitions
failure_slack_hook = frozenset([slack_failure_notification])
