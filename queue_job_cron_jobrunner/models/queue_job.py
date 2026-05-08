# Copyright 2022 Camptocamp SA (https://www.camptocamp.com).
# @author Iván Todorovich <ivan.todorovich@camptocamp.com>
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).

import logging
import traceback
from io import StringIO

from psycopg2 import OperationalError

from odoo import api, models, tools
from odoo.service.model import PG_CONCURRENCY_ERRORS_TO_RETRY

from odoo.addons.queue_job.controllers.main import PG_RETRY
from odoo.addons.queue_job.exception import FailedJobError, RetryableJobError
from odoo.addons.queue_job.job import Job

_logger = logging.getLogger(__name__)


class QueueJob(models.Model):
    _inherit = "queue.job"

    @api.model
    def _acquire_one_job(self):
        """Acquire the next job to be run.

        :returns: queue.job record (locked for update)
        """
        # TODO: This method should respect channel priority and capacity,
        #       rather than just fetching them by creation date.
        self.env.flush_all()
        self.env.cr.execute(
            """
            SELECT id
            FROM queue_job
            WHERE state = 'pending'
            AND (eta IS NULL OR eta <= (now() AT TIME ZONE 'UTC'))
            ORDER BY priority, date_created
            LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED
            """
        )
        row = self.env.cr.fetchone()
        return self.browse(row and row[0])

    def _process(self, commit=False):
        """Process the job"""
        self.ensure_one()
        job = Job._load_from_db_record(self)
        # Set it as started
        job.set_started()
        job.store()
        _logger.debug("%s started", job.uuid)
        # TODO: Commit the state change so that the state can be read from the UI
        #       while the job is processing. However, doing this will release the
        #       lock on the db, so we need to find another way.
        # if commit:
        #     self.env.flush_all()
        #     self.env.cr.commit()

        # Actual processing
        try:
            try:
                with self.env.cr.savepoint():
                    job.perform()
                    job.set_done()
                    job.store()
            except OperationalError as err:
                # Automatically retry the typical transaction serialization errors
                if err.pgcode not in PG_CONCURRENCY_ERRORS_TO_RETRY:
                    raise
                message = tools.ustr(err.pgerror, errors="replace")
                job.postpone(result=message, seconds=PG_RETRY)
                job.set_pending(reset_retry=False)
                job.store()
                _logger.debug("%s OperationalError, postponed", job)

        except RetryableJobError as err:
            # delay the job later, requeue
            job.postpone(result=str(err), seconds=5)
            job.set_pending(reset_retry=False)
            job.store()
            _logger.debug("%s postponed", job)

        except (FailedJobError, Exception):
            with StringIO() as buff:
                traceback.print_exc(file=buff)
                _logger.error(buff.getvalue())
                job.set_failed(exc_info=buff.getvalue())
                job.store()

        if commit:  # pragma: no cover
            self.env.flush_all()
            self.env.cr.commit()  # pylint: disable=invalid-commit

        _logger.debug("%s enqueue depends started", job)
        job.enqueue_waiting()
        _logger.debug("%s enqueue depends done", job)

    @api.model
    def _job_runner(self, commit=True):
        """Short-lived job runner, triggered by async crons"""
        job = self._acquire_one_job()
        while job:
            job._process(commit=commit)
            job = self._acquire_one_job()
            # TODO: If limit_time_real_cron is reached before all the jobs are done,
            #       the worker will be killed abruptly.
            #       Ideally, find a way to know if we're close to reaching this limit,
            #       stop processing, and trigger a new execution to continue.
            #
            # if job and limit_time_real_cron_reached_or_about_to_reach:
            #     self._cron_trigger()
            #     break

    @api.model
    def _cron_trigger(self, at=None):
        """Trigger the cron job runners

        Odoo will prevent concurrent cron jobs from running.
        So, to support parallel execution, we'd need to have (at least) the
        same number of ir.crons records as cron workers.

        All crons should be triggered at the same time.
        """
        crons = self.env["ir.cron"].sudo().search([("queue_job_runner", "=", True)])
        for cron in crons:
            cron._trigger(at=at)

    def _ensure_cron_trigger(self):
        """Create cron triggers for these jobs"""
        records = self.filtered(lambda r: r.state == "pending")
        if not records:
            return
        # Trigger immediate runs
        immediate = any(not rec.eta for rec in records)
        if immediate:
            self._cron_trigger()
        # Trigger delayed eta runs
        delayed_etas = {rec.eta for rec in records if rec.eta}
        if delayed_etas:
            self._cron_trigger(at=list(delayed_etas))

    @api.model
    def _requeue_dead_jobs(self):
        """Re-pend jobs whose worker died mid-execution.

        Ports queue_job.jobrunner.runner.JobRunner._query_requeue_dead_jobs
        for the cron-based runner. Two adaptations vs. the daemon query:

        1. ``COALESCE(date_started, date_enqueued)`` — the cron runner never
           calls ``set_enqueued()``, so ``date_enqueued`` is NULL and the
           daemon's bare ``date_enqueued < ...`` predicate would skip every
           cron-runner job. ``date_started`` is set in ``set_started()``.

        2. Outer ``id IN (... FOR NO KEY UPDATE SKIP LOCKED)`` guard. The
           cron runner holds a row-level lock on ``queue_job`` itself for
           the duration of ``_process`` (acquired by ``_acquire_one_job``'s
           ``FOR NO KEY UPDATE``). We must not requeue a job currently
           held by a live worker. Skip-locked excludes those.

        Threshold (minutes) is configurable via ir.config_parameter
        ``queue_job.dead_job_minutes`` (default 5). Pick a value larger
        than the longest legitimate single-job runtime; a job genuinely
        executing past the threshold will get an extra ``retry`` charged
        against it but will not lose work — the next cron tick re-runs.
        """
        param = self.env["ir.config_parameter"].sudo().get_param(
            "queue_job.dead_job_minutes", default="5",
        )
        try:
            minutes = max(1, int(param))
        except (TypeError, ValueError):
            minutes = 5
        self.env.cr.execute(
            """
            WITH dead AS (
                SELECT id
                FROM queue_job
                WHERE state IN ('enqueued', 'started')
                  AND COALESCE(date_started, date_enqueued)
                      < (now() AT TIME ZONE 'utc' - (%s || ' minutes')::interval)
                  AND (
                      id IN (
                          SELECT queue_job_id
                          FROM queue_job_lock
                          WHERE queue_job_lock.queue_job_id = queue_job.id
                          FOR NO KEY UPDATE SKIP LOCKED
                      )
                      OR NOT EXISTS (
                          SELECT 1
                          FROM queue_job_lock
                          WHERE queue_job_lock.queue_job_id = queue_job.id
                      )
                  )
                FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE queue_job qj
            SET
                state = CASE
                    WHEN qj.max_retries IS NOT NULL
                     AND qj.max_retries != 0
                     AND qj.retry IS NOT NULL
                     AND qj.retry > qj.max_retries
                    THEN 'failed'
                    ELSE 'pending'
                END,
                retry = CASE
                    WHEN qj.state = 'started'
                    THEN COALESCE(qj.retry, 0) + 1
                    ELSE qj.retry
                END,
                exc_name = CASE
                    WHEN qj.max_retries IS NOT NULL
                     AND qj.max_retries != 0
                     AND qj.retry IS NOT NULL
                     AND qj.retry > qj.max_retries
                    THEN 'JobFoundDead'
                    ELSE qj.exc_name
                END,
                exc_info = CASE
                    WHEN qj.max_retries IS NOT NULL
                     AND qj.max_retries != 0
                     AND qj.retry IS NOT NULL
                     AND qj.retry > qj.max_retries
                    THEN 'Job found dead after too many retries'
                    ELSE qj.exc_info
                END,
                date_enqueued = NULL,
                date_started = NULL,
                worker_pid = NULL
            FROM dead
            WHERE qj.id = dead.id
            RETURNING qj.uuid, qj.state
            """,
            (str(minutes),),
        )
        rows = self.env.cr.fetchall()
        if not rows:
            return 0
        repended = sum(1 for _u, s in rows if s == "pending")
        failed = sum(1 for _u, s in rows if s == "failed")
        _logger.warning(
            "requeue_dead_jobs: re-pended=%d failed=%d (threshold=%dm); uuids=%s",
            repended, failed, minutes,
            ", ".join(uuid for uuid, _s in rows),
        )
        # Wake the runner cron so re-pended jobs get picked up immediately.
        if repended:
            self.env["queue.job"].invalidate_model(
                ["state", "retry", "date_enqueued", "date_started", "worker_pid"],
            )
            self._cron_trigger()
        return len(rows)

    @api.model_create_multi
    def create(self, vals_list):
        # When jobs are created, also create the cron trigger
        records = super().create(vals_list)
        records._ensure_cron_trigger()
        return records

    def write(self, vals):
        # When a job state or eta changes, make sure a cron trigger is created
        res = super().write(vals)
        if "state" in vals or "eta" in vals:
            self._ensure_cron_trigger()
        return res
