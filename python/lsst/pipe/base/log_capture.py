# This file is part of pipe_Base.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This software is dual licensed under the GNU General Public License and also
# under a 3-clause BSD license. Recipients may choose which of these licenses
# to use; please see the files gpl-3.0.txt and/or bsd_license.txt,
# respectively.  If you choose the GPL option then the following text applies
# (but note that there is still no warranty even if you opt for BSD instead):
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

__all__ = ["LogCapture"]

import dataclasses
import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from logging import FileHandler

import pydantic

from lsst.daf.butler import Butler, LimitedButler, Quantum
from lsst.daf.butler._rubin.temporary_for_ingest import TemporaryForIngest
from lsst.daf.butler.logging import (
    ButlerLogRecord,
    ButlerLogRecordHandler,
    ButlerLogRecords,
    ButlerMDC,
    JsonLogFormatter,
)
from lsst.utils.introspection import get_full_type_name

from ._status import ExceptionInfo, InvalidQuantumError
from ._task_metadata import TaskMetadata
from .automatic_connection_constants import METADATA_OUTPUT_TEMPLATE
from .pipeline_graph import TaskNode

_LOG = logging.getLogger(__name__)


class _ExecutionLogRecordsExtra(pydantic.BaseModel):
    """Extra information about a quantum's execution stored with logs.

    This middleware-private model includes information that is not directly
    available via any public interface, as it is used exclusively for
    provenance extraction and then made available through the provenance
    quantum graph.
    """

    exception: ExceptionInfo | None = None
    """Exception information for this quantum, if it failed.
    """

    metadata: TaskMetadata | None = None
    """Metadata for this quantum, if it failed.

    Metadata datasets are written if and only if a quantum succeeds, but we
    still want to capture metadata from failed attempts, so we store it in the
    log dataset.  This field is always `None` when the quantum succeeds,
    because in that case the metadata is already stored separately.
    """

    previous_process_quanta: list[uuid.UUID] = pydantic.Field(default_factory=list)
    """The IDs of other quanta previously executed in the same process as this
    one.
    """

    logs: list[ButlerLogRecord] = pydantic.Field(default_factory=list)
    """Logs for this attempt.

    This is always empty for the most recent attempt, because that stores logs
    in the main section of the butler log records.
    """

    previous_attempts: list[_ExecutionLogRecordsExtra] = pydantic.Field(default_factory=list)
    """Information about previous attempts to run this task within the same
    `~lsst.daf.butler.CollectionType.RUN` collection.

    This is always empty for any attempt other than the most recent one,
    as all previous attempts are flattened into one list.
    """

    def attach_previous_attempt(self, log_records: ButlerLogRecords) -> None:
        """Attach logs from a previous attempt to this struct.

        Parameters
        ----------
        log_records : `lsst.daf.butler.ButlerLogRecords`
            Logs from a past attempt to run a quantum.
        """
        previous = self.model_validate(log_records.extra)
        previous.logs.extend(log_records)
        self.previous_attempts.extend(previous.previous_attempts)
        self.previous_attempts.append(previous)
        previous.previous_attempts.clear()


@dataclasses.dataclass
class _LogCaptureContext:
    """Controls for log capture returned by the `LogCapture.capture_logging`
    context manager.
    """

    store: bool = True
    """Whether to store logs at all."""

    extra: _ExecutionLogRecordsExtra = dataclasses.field(default_factory=_ExecutionLogRecordsExtra)
    """Extra information about the quantum's execution to store for provenance
    extraction.
    """

    def record_exception(self, exc: Exception) -> None:
        """Store information about an exception, unless that was already done.

        Parameters
        ----------
        exc : `Exception`
            Exception that made the quantum fail.
        """
        if self.extra.exception is None:
            self.extra.exception = ExceptionInfo(
                type_name=get_full_type_name(exc), message=str(exc), metadata={}
            )


class LogCapture:
    """Class handling capture of logging messages and their export to butler.

    Parameters
    ----------
    butler : `~lsst.daf.butler.LimitedButler`
        Data butler with limited API.
    full_butler : `~lsst.daf.butler.Butler` or `None`
        Data butler with full API, or `None` if full Butler is not available.
        If not none, then this must be the same instance as ``butler``.
    """

    stream_json_logs = True
    """If True each log record is written to a temporary file and ingested
    when quantum completes. If False the records are accumulated in memory
    and stored in butler on quantum completion. If full butler is not available
    then temporary file is not used."""

    def __init__(
        self,
        butler: LimitedButler,
        full_butler: Butler | None,
    ):
        self.butler = butler
        self.full_butler = full_butler

    @classmethod
    def from_limited(cls, butler: LimitedButler) -> LogCapture:
        return cls(butler, None)

    @classmethod
    def from_full(cls, butler: Butler) -> LogCapture:
        return cls(butler, butler)

    @contextmanager
    def capture_logging(
        self, task_node: TaskNode, /, quantum: Quantum, records: ButlerLogRecords | None = None
    ) -> Iterator[_LogCaptureContext]:
        """Configure logging system to capture logs for execution of this task.

        Parameters
        ----------
        task_node : `~lsst.pipe.base.pipeline_graph.TaskNode`
            The task definition.
        quantum : `~lsst.daf.butler.Quantum`
            Single Quantum instance.
        records : `lsst.daf.butler.logging.ButlerLogRecords`, optional
            Log record container to append to and save.  If provided, streaming
            mode is disabled (since we'll be saving logs in memory anyway).

        Notes
        -----
        Expected to be used as a context manager to ensure that logging
        records are inserted into the butler once the quantum has been
        executed:

        .. code-block:: py

           with self.capture_logging(task_node, quantum):
               # Run quantum and capture logs.

        Ths method can also setup logging to attach task- or
        quantum-specific information to log messages. Potentially this can
        take into account some info from task configuration as well.
        """
        # include quantum dataId and task label into MDC
        mdc = {"LABEL": task_node.label, "RUN": ""}
        if quantum.dataId:
            mdc["LABEL"] += f":{quantum.dataId}"

        metadata_ref = quantum.outputs[METADATA_OUTPUT_TEMPLATE.format(label=task_node.label)][0]
        mdc["RUN"] = metadata_ref.run

        ctx = _LogCaptureContext()
        log_dataset_name = (
            task_node.log_output.dataset_type_name if task_node.log_output is not None else None
        )

        # Add a handler to the root logger to capture execution log output.
        if log_dataset_name is not None:
            try:
                [ref] = quantum.outputs[log_dataset_name]
            except LookupError as exc:
                raise InvalidQuantumError(
                    f"Quantum outputs is missing log output dataset type {log_dataset_name};"
                    " this could happen due to inconsistent options between QuantumGraph generation"
                    " and execution"
                ) from exc
            # Either accumulate into ButlerLogRecords or stream JSON records to
            # file and ingest that (ingest is possible only with full butler).
            if self.stream_json_logs and self.full_butler is not None and records is None:
                with TemporaryForIngest(self.full_butler, ref) as temporary:
                    log_handler_file = FileHandler(temporary.ospath)
                    log_handler_file.setFormatter(JsonLogFormatter())
                    logging.getLogger().addHandler(log_handler_file)

                    try:
                        with ButlerMDC.set_mdc(mdc):
                            yield ctx
                    except Exception as exc:
                        ctx.record_exception(exc)
                        raise
                    else:
                        # If the quantum succeeded, the metadata is saved
                        # separately.
                        ctx.extra.metadata = None
                    finally:
                        # Ensure that the logs are stored in butler.
                        logging.getLogger().removeHandler(log_handler_file)
                        log_handler_file.close()
                        if ctx.extra:
                            with open(temporary.ospath, "a") as log_stream:
                                # The lists are modified in place, so they do
                                # not count as set.
                                ButlerLogRecords.write_streaming_extra(
                                    log_stream, ctx.extra.model_dump_json(exclude_defaults=True)
                                )
                        if ctx.store:
                            temporary.ingest()

            else:
                log_handler_memory = ButlerLogRecordHandler(records)
                logging.getLogger().addHandler(log_handler_memory)

                try:
                    with ButlerMDC.set_mdc(mdc):
                        yield ctx
                except Exception as exc:
                    ctx.record_exception(exc)
                    raise
                else:
                    # If the quantum succeeded, we don't need to save the
                    # metadata in the logs, because we'll have saved them in
                    # the metadata.
                    ctx.extra.metadata = None
                finally:
                    log_handler_memory.records.extra = ctx.extra.model_dump()
                    # Ensure that the logs are stored in butler.
                    logging.getLogger().removeHandler(log_handler_memory)
                    if ctx.store:
                        self._store_log_records(quantum, log_dataset_name, log_handler_memory)

        else:
            with ButlerMDC.set_mdc(mdc):
                yield ctx

    def _store_log_records(
        self, quantum: Quantum, dataset_type: str, log_handler: ButlerLogRecordHandler
    ) -> None:
        # DatasetRef has to be in the Quantum outputs, can lookup by name.
        try:
            [ref] = quantum.outputs[dataset_type]
        except LookupError as exc:
            raise InvalidQuantumError(
                f"Quantum outputs is missing log output dataset type {dataset_type};"
                " this could happen due to inconsistent options between QuantumGraph generation"
                " and execution"
            ) from exc

        self.butler.put(log_handler.records, ref)
