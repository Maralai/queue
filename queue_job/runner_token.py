"""Token the job runner presents when it asks a worker to run a job.

Both sides read the server admin password from the Odoo config, so the worker
can reject a request that did not come from the runner.
"""

import hashlib
import hmac

from odoo.tools import config

HEADER = "X-Queue-Job-Token"


def runner_token(job_uuid):
    secret = config.get("admin_passwd") or ""
    if not secret or not job_uuid:
        return ""
    return hmac.new(
        secret.encode(),
        str(job_uuid).encode(),
        hashlib.sha256,
    ).hexdigest()
