lsst-pipe-base v30.0.13 (2026-12-08)
====================================

Bug Fixes
---------

- Fetching any dataset stored in a remote provenance graph now uses partial reads even when the Butler cache is enabled. (`DM-57392 <https://rubinobs.atlassian.net/browse/DM-57392>`_)


lsst-pipe-base v30.0.12 (2026-10-27)
====================================

New Features
------------

- Improved ``provenance-report`` CLI command.

  Added support for a ``--format`` option flag to choose between default ``table`` output and a new ``json`` output format.

  When JSON output is requested, the table output is serialized to JSON.
  In this JSON output, each table row is a dict of column-values.
  In this mode, Caveat codes are expanded into an array of JSON objects with ``token``, ``code``, and ``count`` keys.
  The JSON output includes a ``legend`` object to assist in documenting the Caveat codes.

  The table output is improved by printing a legend for the Caveat codes. (`DM-55803 <https://rubinobs.atlassian.net/browse/DM-55803>`_)


Bug Fixes
---------

- Improved previously-incomplete guards against zstandard compression dictionary training failures in ``butler aggregate-graph``.

  Dictionary training can fail if the sample count is too small, not just if the total sample size is too large. (`DM-55525 <https://rubinobs.atlassian.net/browse/DM-55525>`_)
- Fixed pipeline graph visualizations so that prerequisite inputs are no longer merged with regular inputs and edges from merged prerequisite inputs are drawn dashed.
  Mermaid output now also draws prerequisite edges dashed for unresolved pipeline graphs. (`DM-56547 <https://rubinobs.atlassian.net/browse/DM-56547>`_)


lsst-pipe-base v30.0.11 (2026-08-13)
====================================

Other Changes and Additions
---------------------------

- Now allow regular mutable mappings for metadata failure annnotations. (`DM-55521 <https://rubinobs.atlassian.net/browse/DM-55521>`_)


lsst-pipe-base v30.0.10 (2026-07-20)
====================================

Bug Fixes
---------

- Explicitly disabled implicit threading inside each multiprocessing worker process.
  Runtime thread limits applied in the parent process do not propagate to spawned processes and inherited environment variables only cover libraries that have not yet created their thread pools. (`DM-55482 <https://rubinobs.atlassian.net/browse/DM-55482>`_)
- `PipelineGraph.register_dataset_types` now conforms each dataset type to the butler's dimension universe before registration.
  This allows a quantum graph resolved against one universe version to be executed with a butler using a different but compatible universe, such as a local butler repository created by an earlier run.
  `SimplePipelineExecutor.use_local_butler` also now creates the local data repository with the source butler's dimension universe. (`DM-55542 <https://rubinobs.atlassian.net/browse/DM-55542>`_)


lsst-pipe-base v30.0.9 (2026-07-14)
===================================

New Features
------------

- Added ``retained_dataset_types`` parameter to ``QuantumGraphBuilder`` and ``SeparablePipelineExecutor``. (`DM-54879 <https://rubinobs.atlassian.net/browse/DM-54879>`_)
- Added ``prune_unanchored_quanta`` parameter to ``QuantumGraphBuilder`` (`DM-55320 <https://rubinobs.atlassian.net/browse/DM-55320>`_)


Bug Fixes
---------

- Fixed zstd failure in ``butler aggregate-graph`` when logs are really huge. (`DM-55232 <https://rubinobs.atlassian.net/browse/DM-55232>`_)


lsst-pipe-base v30.0.8 (2026-06-09)
===================================

Other Changes and Additions
---------------------------

- Added garbage collection metrics to ``SingleQuantumExecutor`` with metrics stored in task metadata under ``quantum.gc_metrics`` key. (`DM-54645 <https://rubinobs.atlassian.net/browse/DM-54645>`_)


lsst-pipe-base v30.0.6 (2026-04-06)
===================================

New Features
------------

- Modified provenance writing such that provenance gathered from in-process execution (i.e. ``SeparablePipelineExecutor`` and ``MPGraphExecutor``) is still written when a task raises an exception and the executor successfully catches it and continues with other tasks.

  This also includes task construction in the quantum executor's error-handling logic, so exceptions raised at that point do not break provenance writing or require any other special-casing at higher levels. (`DM-54162 <https://rubinobs.atlassian.net/browse/DM-54162>`_)


Bug Fixes
---------

- Fixed "-" not being able to be in a name specified in ``PipelineGraph`` select. (`DM-54319 <https://rubinobs.atlassian.net/browse/DM-54319>`_)


lsst-pipe-base v30.0.4 (2026-02-23)
===================================

Bug Fixes
---------

- Fixed a bug in ``butler provenance-report`` that caused an exception to be raised when trying to print an empty table. (`DM-54084 <https://rubinobs.atlassian.net/browse/DM-54084>`_)


Other Changes and Additions
---------------------------

- Modified ``PipelineStepTester`` class to allow it to take ``ResourcePath`` URIs as well as file paths. (`DM-50999 <https://rubinobs.atlassian.net/browse/DM-50999>`_)


lsst-pipe-base v30.0.2 (2026-02-06)
===================================

Bug Fixes
---------

- Fixed a Pydantic validation error reading ``TaskMetadata`` from provenance files, caused by incorrect JSON handling of NaN/inf. (`DM-54057 <https://rubinobs.atlassian.net/browse/DM-54057>`_)


lsst-pipe-base v30.0.1 (2026-02-03)
===================================

Dropped support for Python 3.11.
Tested on Python 3.14.

New Features
------------

- Added the ``butler ingest-provenance`` command to ingest the provenance quantum graphs written by ``butler aggregate-graph``. (`DM-52738 <https://rubinobs.atlassian.net/browse/DM-52738>`_)
- Add report tooling (similar to ``pipetask report``, but faster) to the ``ProvenanceQuantumGraph`` class and the ``butler`` command line (as the new ``provenance-report`` subcommand).

  Updatec ``butler ingest-graph`` to delete now-empty config/metadata/log directories.

  Fix a bug that causes provenance quantum graphs to fail to be written if the address file grew to larger than 2G. (`DM-53851 <https://rubinobs.atlassian.net/browse/DM-53851>`_)


API Changes
-----------

- Modified ``Instrument.importAll`` so that it now returns information on the instrument classes that were loaded successfully. (`DM-53882 <https://rubinobs.atlassian.net/browse/DM-53882>`_)


Bug Fixes
---------

- Fixed ``aggregator-graph`` handling of killed subprocesses to avoid hangs.

  Fixed a race condition in ``aggregate-graph`` that could cause hanging at shutdown on small graphs. (`DM-53913 <https://rubinobs.atlassian.net/browse/DM-53913>`_)
- Fixed a bug that caused provenance recording to fail in ``SeparablePipelineExecutor`` when ``NoWorkFound`` chaining occurs. (`DM-53977 <https://rubinobs.atlassian.net/browse/DM-53977>`_)


Other Changes and Additions
---------------------------

- Now guard against quantum graph builds in which the initial query produces many more result rows than end up in the final graph, which can lead to catastrophically large dimension data storage in the QG file. (`DM-53773 <https://rubinobs.atlassian.net/browse/DM-53773>`_)
- Bumped minimum Python version to 3.12. (`DM-53998 <https://rubinobs.atlassian.net/browse/DM-53998>`_)


lsst-pipe-base v30.0.0 (2026-01-16)
===================================

New Features
------------

- Added support for healpix (and other non-database dimensions) in quantum graph builder. (`DM-51176 <https://rubinobs.atlassian.net/browse/DM-51176>`_)
- Added filtering out dataset refs that the destination butler already knows in ``transfer_from_graph`` as well as dividing the transfer into smaller chunks to speed up restarts. (`DM-51273 <https://rubinobs.atlassian.net/browse/DM-51273>`_)
- Added handling of ``PrerequisiteInput`` in ``QuantaAdjuster``, with a corresponding unit test. (`DM-51509 <https://rubinobs.atlassian.net/browse/DM-51509>`_)
- Added ``PredictedQuantumGraph``, a replacement for the ``QuantumGraph`` class with more efficient I/O (via a new file format and more partial-read flexibility).

  The new ``PredictedQuantumGraph`` is now the default in most tooling, and the new format can be opted into via the ``.qg`` (instead of ``.qgraph``) file extension.
  New files can be read with the old class and vice versa.

  The ``QuantumGraph`` class will eventually be deprecated along with much of the current provenance reporting tooling, but only when the new provenance ecosystem is fully in place. (`DM-51850 <https://rubinobs.atlassian.net/browse/DM-51850>`_)
- Added a ``rename`` dict in ``ImportIR`` to support renaming task labels, with corresponding unit tests. (`DM-52168 <https://rubinobs.atlassian.net/browse/DM-52168>`_)
- Added the new ``ProvenanceQuantumGraph`` class and the ``aggregate-graph`` tool (a replacement for ``transfer-from-graph``) that writes it at the end of batch runs. (`DM-52360 <https://rubinobs.atlassian.net/browse/DM-52360>`_)
- Improved provenance tracking for failed quanta and retries.

  By storing extra information in the log datasets written during execution,
  we can record caught exceptions, track which other quanta have
  already executed in the same process, and keep track of previous attempts to
  run the same quantum. (`DM-53019 <https://rubinobs.atlassian.net/browse/DM-53019>`_)
- Added provenance writing support to ``MPGraphExecutor`` and ``SeparablePipelineExecutor``. (`DM-53622 <https://rubinobs.atlassian.net/browse/DM-53622>`_)


API Changes
-----------

- Moved pipeline executors and their support code here, from ``lsst.ctrl.mpexec``.

  This included minor API changes for ``SingleQuantumExecutor`` as well: consistent snake-case naming, keyword-only arguments for construction, and a switch to private instance attributes. (`DM-48980 <https://rubinobs.atlassian.net/browse/DM-48980>`_)


Bug Fixes
---------

- Fixed ``transfer-from-graph`` to update chain when asked and output run collection exists even if didn't transfer any datasets. (`DM-51821 <https://rubinobs.atlassian.net/browse/DM-51821>`_)
- Fixed bug in ``transfer_from_graph`` where the input collections were not flattened before adding to a new output chain. (`DM-52004 <https://rubinobs.atlassian.net/browse/DM-52004>`_)
- Fixed bug where the log's ``MDC.RUN`` was the empty string when using a quantum-backed butler. (`DM-52676 <https://rubinobs.atlassian.net/browse/DM-52676>`_)
- Fixed a bug that caused ``PipelineGraph`` objects to be marked as unresolved when loaded from disk. (`DM-52787 <https://rubinobs.atlassian.net/browse/DM-52787>`_)


Other Changes and Additions
---------------------------

- The ``Instrument.configPaths`` property can now refer to ``lsst.resources.ResourcePath`` URIs as well as strings (paths or URI strings). (`DM-33226 <https://rubinobs.atlassian.net/browse/DM-33226>`_)
- Updated pipe_base code to use the constants defined in ``automatic_connection_constants.py``. (`DM-52676 <https://rubinobs.atlassian.net/browse/DM-52676>`_)
- Uses UUIDs instead of internal integer IDs in new quantum graph storage.

  This includes backwards compatibility read support for predicted quantum graphs, but not provenance quantum graphs, because those are still experimental anyway.

  This increases the size of the files by ~6%, but it simplifies the codebase and will make consolidating multiple small provenance quantum graphs (as we
  currently anticipate doing for prompt processing) much more efficient. (`DM-53174 <https://rubinobs.atlassian.net/browse/DM-53174>`_)
- Used context managers to ensure that database resources are freed. (`DM-53370 <https://rubinobs.atlassian.net/browse/DM-53370>`_)
- Added more logging for the later steps of QG building. (`DM-53636 <https://rubinobs.atlassian.net/browse/DM-53636>`_)


An API Removal or Deprecation
-----------------------------

- Removes the ``buildExecutionButler`` function and all supporting code.

  Execution butlers (read-only SQLite databases used for batch execution) have been fully superseded by ``lsst.daf.butler.QuantumBackedButler``. (`DM-52044 <https://rubinobs.atlassian.net/browse/DM-52044>`_)


lsst-pipe-base v29.1.0 (2025-06-13)
===================================

New Features
------------

- Introduced a graph-style visualization of pipeline processing that annotates nodes with their status using ``QuantumProvenanceGraph`` data. (`DM-48206 <https://rubinobs.atlassian.net/browse/DM-48206>`_)
- Integrated ``mermaid-py`` for rendering pipeline visualizations as SVG/PNG images. (`DM-48482 <https://rubinobs.atlassian.net/browse/DM-48482>`_)
- Added ``PipelineTask.select`` and and ``PipelineTask.select_tasks``, which use a small custom expression language to select subsets of a pipeline.

  This functionality is intended to eventually be made available on the ``pipetask`` command-line and possibly in ``Pipeline`` YAML definitions, but this change just adds it to the ``PipelineGraph`` Python interface while design work continues on making it available more broadly. (`DM-48913 <https://rubinobs.atlassian.net/browse/DM-48913>`_)
- Added a quantum graph generation hook that allows tasks to adjust all of their quanta (in limited ways) at once. (`DM-49300 <https://rubinobs.atlassian.net/browse/DM-49300>`_)
- ``AllDimensionQuantumGraphBuilder`` now accepts one or more Astropy tables of data IDs as constraints. (`DM-49949 <https://rubinobs.atlassian.net/browse/DM-49949>`_)
- Added support for moving outputs from one quantum to another in the ``adjust_all_quanta`` hook, as well as access to a ``Butler`` instance with implementations of that hook. (`DM-50539 <https://rubinobs.atlassian.net/browse/DM-50539>`_)


Bug Fixes
---------

- Fixed unintentional exceptions from building an empty ``QuantumGraph``. (`DM-49763 <https://rubinobs.atlassian.net/browse/DM-49763>`_)
- Fixed pipeline incorrect step-validation failures caused by further subsetting a pipeline with an empty step. (`DM-50107 <https://rubinobs.atlassian.net/browse/DM-50107>`_)
- Fixed quantum graph builder logging to correctly identify when the initial butler query actually starts returning rows. (`DM-50969 <https://rubinobs.atlassian.net/browse/DM-50969>`_)


Performance Enhancement
-----------------------

- Added parallelization and quantum-backed butler usage to ``QuantumProvenanceGraph`` to speed up metadata reads.

  By default, ``QuantumProvenanceGraph`` now uses quantum-backed butler and only reads metadata for quanta for which at least one predicted output was not produced (``read_caveats='lazy'``). (`DM-49440 <https://rubinobs.atlassian.net/browse/DM-49440>`_)
- When reading a full ``QuantumGraph`` file from a remote location (i.e. a non-POSIX URI), first copy the file into a temporary local location. (`DM-50041 <https://rubinobs.atlassian.net/browse/DM-50041>`_)


Other Changes and Additions
---------------------------

- Added ability to select specific dataset types when transferring datasets from a graph. (`DM-50885 <https://rubinobs.atlassian.net/browse/DM-50885>`_)


lsst-pipe-base v29.0.0 (2025-03-25)
===================================

New Features
------------

- * Modified ``QuantumContext`` such that it now tracks all datasets that are retrieved and records them in ``dataset_provenance``.
    This provenance is then passed to Butler on ``put()``.
  * Added ``QuantumContext.add_additional_provenance()`` to allow a pipeline task author to attach additional provenance information to be recorded and associated with a particular input dataset. (`DM-35396 <https://rubinobs.atlassian.net/browse/DM-35396>`_)
- Finished support for "steps" in pipelines and pipeline graphs.

  Steps are an ordered sequence of special pipeline subsets that provide extra information and validation about how pipelines should actually be run. (`DM-46023 <https://rubinobs.atlassian.net/browse/DM-46023>`_)
- Added Mermaid for pipeline and quantum graph visualization with tools for documentation/presentation purposes. (`DM-46503 <https://rubinobs.atlassian.net/browse/DM-46503>`_)
- Added ``zip-from-graph`` subcommand for ``butler`` command-line to enable output artifacts associated with a graph to be combined into a Zip archive. (`DM-46776 <https://rubinobs.atlassian.net/browse/DM-46776>`_)
- Added ``UpstreamFailureNoWorkFound``, an exception that is handled the same way as ``NoWorkFound`` that indicates that the root problem is probably in an upstream ``PipelineTask``. (`DM-46948 <https://rubinobs.atlassian.net/browse/DM-46948>`_)
- Plugin discovery is now automated through Python entry points when using ``pip``.
  It is now an error if the ``DAF_BUTLER_PLUGINS`` environment variable is set for this package. (`DM-47143 <https://rubinobs.atlassian.net/browse/DM-47143>`_)
- * Added new command-line ``butler retrieve-artifacts-for-quanta`` which can be used to retrieve input or output datasets associated with a graph or specific quanta.
  * Added new ``QuantumGraph.get_refs()`` method to retrieve dataset refs from a graph. (`DM-47328 <https://rubinobs.atlassian.net/browse/DM-47328>`_)
- Add the ``QuantumSuccessCaveats`` flag enum, which can be used to report on ``NoWorkFound`` and other qualified successes in execution.

  This adds the flag enum itself and functionality in ``QuantumProvenanceGraph`` (which backs ``pipetask report --force-v2``) to include it in reports.
  It relies on additional changes in ``lsst.ctrl.mpexec.SingleQuantumExecutor`` to write the caveat flags into task metadata. (`DM-47730 <https://rubinobs.atlassian.net/browse/DM-47730>`_)
- ``QuantumProvenanceGraph`` and ``pipetask report --force-v2`` can now report on exceptions raised and then ignored via the ``--no-raise-on-partial-outputs`` option.

  Exceptions that lead to task failures are not yet tracked, because we do not write task metadata for failures and hence have nowhere to put the information. (`DM-48536 <https://rubinobs.atlassian.net/browse/DM-48536>`_)
- Swapped to the new butler query system in ``QuantumGraph`` generation.

  This change should be mostly transparent to users, aside from small changes in speed (typically faster, but not always). (`DM-45896 <https://rubinobs.atlassian.net/browse/DM-45896>`_)

Bug Fixes
---------

- Fixed a bug in QG generation that could lead to an error when using ``--skip-existing-in`` on a collection that had a successful quantum that did not write all of its predicted outputs. (`DM-49266 <https://rubinobs.atlassian.net/browse/DM-49266>`_)


Performance Enhancement
-----------------------

- ``QuantumGraph`` generation has been partially rewritten to support building larger graphs and build all graphs faster.

  With this change, ``QuantumGraph`` generation no longer uses a long-lived temporary table in the butler database for followup queries, and instead uploads a set of data IDs to the database for each query.
  In addition, the algorithm for adding nodes and edges from the data ID query results has been reworked to duplicate irrelevant dimensions earlier, making it much faster. (`DM-49296 <https://rubinobs.atlassian.net/browse/DM-49296>`_)


Other Changes and Additions
---------------------------

- Modified ``TaskMetadata`` such that it can now be assigned an empty list.
  This list can be retrieved with ``getArray`` but if an attempt is made to get a scalar `KeyError` will be raised. (`DM-35396 <https://rubinobs.atlassian.net/browse/DM-35396>`_)
- ``QuantumGraph`` generation will no longer fail when the ``--dataset-query-constraint`` argument includes a dataset type that is not relevant for one or more pipeline subgraphs. (`DM-47505 <https://rubinobs.atlassian.net/browse/DM-47505>`_)


lsst-pipe-base v28.0.0 (2024-11-21)
===================================

New Features
------------

- Added support for initializing processing output runs with just a pipeline graph, not a quantum graph.

  This also moves much of the logic for initializing output runs from ``lsst.ctrl.mpexec.PreExecInit`` to ``PipelineGraph`` and ``QuantumGraph`` methods. (`DM-38041 <https://rubinobs.atlassian.net/browse/DM-38041>`_)
- Added functionality to aggregate multiple ``QuantumProvenanceGraph.Summary`` objects into one ``Summary`` for a holistic report.

  While the ``QuantumProvenanceGraph`` was designed to resolve processing over dataquery-identified groups, ``QuantumProvenanceGraph.aggregate`` is designed to combine multiple group-level reports into one which totals the successes,issues, and failures over the same section of pipeline. (`DM-41605 <https://rubinobs.atlassian.net/browse/DM-41605>`_)
- Created a ``QuantumProvenanceGraph`` class, which details the status of every quantum and dataset over multiple attempts at executing graphs, noting when quanta have been recovered.

  Steps through all the quantum graphs associated with certain tasks or
  processing steps.
  For each graph/attempt, the status of each quantum and dataset is recorded in ``QuantumProvenanceGraph.add_new_graph`` and outcomes of quanta over multiple runs are resolved in ``QuantumProvenanceGraph.resolve_duplicates``.
  At the end of this process, we can combine all attempts into a summary.
  This serves to answer the question "What happened to this data ID?" in a holistic sense. (`DM-41711 <https://rubinobs.atlassian.net/browse/DM-41711>`_)
- Included the number of expected instances in ``pipetask report`` task-level summary for the ``QuantumGraphExecutionReport``. (`DM-44368 <https://rubinobs.atlassian.net/browse/DM-44368>`_)
- Added mocking support for tasks that write regular datasets with config, log, or metadata storage classes. (`DM-44583 <https://rubinobs.atlassian.net/browse/DM-44583>`_)
- Added new ``show_dot`` functionality.

  Refactored the existing pipeline graph ``show`` function, implementing a new ``parse_display_args`` function to handle the parsing of the ``--dot`` argument.
  The ``show_dot`` function is then implemented to display the pipeline graph as a dot file.
  A notable user-visible change is that output dataset types with common dimensions and storage classes will now be grouped together in dot files.
  This change was implemented in order to save space for otherwise very large dot files. (`DM-44647 <https://rubinobs.atlassian.net/browse/DM-44647>`_)
- Removed the prohibition on optional regular (i.e., non-prerequisite) input connections.

  Optional inputs can be declared by passing ``minimum=0`` in the connection definition. (`DM-45457 <https://rubinobs.atlassian.net/browse/DM-45457>`_)
- Storage class conversions of component dataset types are now supported in pipelines. (`DM-46064 <https://rubinobs.atlassian.net/browse/DM-46064>`_)


API Changes
-----------

- Relocated the "dot tools" from ``lsst.ctrl.mpexec.dotTools`` to ``lsst.pipe.base.dot_tools`` unchanged. (`DM-45701 <https://rubinobs.atlassian.net/browse/DM-45701>`_)


Bug Fixes
---------

- Appended failed quanta to a list and then return for ``pipetask report``.
  The previous version of the human-readable report only reported the first failed quantum by exiting the loop upon finding it. (`DM-44091 <https://rubinobs.atlassian.net/browse/DM-44091>`_)
- Fixed support for task metadata as inputs in the ``PipelineTask`` mocking system. (`DM-45536 <https://rubinobs.atlassian.net/browse/DM-45536>`_)
- Explanatory logs for "initial data ID query returned no rows" now appear as a single log message instead of one entry per line.
  This improves display in log aggregators, but there is no change to console behavior. (`DM-45722 <https://rubinobs.atlassian.net/browse/DM-45722>`_)


Other Changes and Additions
---------------------------

- Added ``pipe.base.utils.RegionTimeInfo``, a container for serializing pairs of sky region and timespan.
  It's intended for several specific applications when running the AP pipeline. (`DM-43020 <https://rubinobs.atlassian.net/browse/DM-43020>`_)
- Added an optional parameter to ``PipelineStepTester`` that lets configs be tweaked before testing.
  This is needed for AP pipelines, whose APDB config cannot be defaulted, and is not intended for wide adoption. (`DM-43960 <https://rubinobs.atlassian.net/browse/DM-43960>`_)
- Explanatory logs for "initial data ID query returned no rows" are now reported at ``ERROR``, not ``CRITICAL``, level. (`DM-45722 <https://rubinobs.atlassian.net/browse/DM-45722>`_)
- Added a DEBUG-level log message into ``_pipeline_graph.py`` to signify which task is being run. (`DM-46351 <https://rubinobs.atlassian.net/browse/DM-46351>`_)


An API Removal or Deprecation
-----------------------------

- Removed deprecated code scheduled to be removed after v27:

  * Removed ``lsst.pipe.base.graphBuilder``.
  * Removed ``lsst.pipe.base.pipeTools``.
  * Removed ``lsst.pipe.base.BaseConnection.makeDatasetType``
  * Removed ``Pipeline.toExpandedPipeline`` (replaced by ``to_graph``).
  * Removed ``PipelineDatasetTypes`` and ``TaskDatasetTypes``.
  * Removed ``QuantumGraphBuilderError``.
  * APIs no longer accept ``TaskDef``. (`DM-40443 <https://rubinobs.atlassian.net/browse/DM-40443>`_)


lsst-pipe-base 27.0.0 (2024-05-29)
==================================

New Features
------------

- Added a manifest checker which walks an executed quantum graph to generate a
  summary report containing information about produced dataset types, missing data, and failures. (`DM-37163 <https://rubinobs.atlassian.net/browse/DM-37163>`_)
- Updated the open-source license to allow for the code to be distributed with either GPLv3 or BSD 3-clause license. (`DM-37231 <https://rubinobs.atlassian.net/browse/DM-37231>`_)
- Rewrote quantum graph generation.

  The new algorithm is much faster, more extensible, and easier to maintain (especially when storage-class conversions are present in a pipeline).
  It also allows ``PipelineTasks`` to raise ``NoWorkFound`` or otherwise restrict their outputs during quantum-graph generation and immediately affect the downstream graph. (`DM-38498 <https://rubinobs.atlassian.net/browse/DM-38498>`_)
- Added a new subpackage, ``lsst.pipe.base.pipeline_graph``, for text-art visualization of pipeline graphs. (`DM-39779 <https://rubinobs.atlassian.net/browse/DM-39779>`_)
- Added an option to the interface for creating subsets of whole pipelines which allows control over how named subsets within the pipeline are modified when labels are missing from the new subsetted pipeline.
  The previous behavior is the new default, that is to drop any named subsets within the pipeline that contain a task label for which there is no task with that label defined.
  The new option is to to edit each named subset to remove the extra label from the named subset, but otherwise leaving it in the new subsetted pipeline.
  The interface has been modified in ``Pipeline`` and also the lower level ``PipelineIR``, though the latter should rarely be used directly. The new argument is implemented as an enum option, and can be most easily accessed from the ``Pipeline`` class as ``Pipeline.PipelineSubsetCtrl.(DROP/EDIT)``.
  This interface is available through YAML pipeline specification by specifying the ``labeledSubsetModifyMode`` key when writing YAML import defectives.

  New Python interfaces were added for manipulating labeled subsets in a pipeline.
  These include; ``Pipeline.subsets`` which is a property returning a `dict` of subset labels to sets of task labels, ``Pipeline.addLabeledSubset`` to add a new labeled subset to a ``Pipeline``, and ``Pipeline.removeLabeledSubset`` to remove a labeled subset from a pipeline. (`DM-41203 <https://rubinobs.atlassian.net/browse/DM-41203>`_)
- Added ``QuantumGraph`` summary. (`DM-41542 <https://rubinobs.atlassian.net/browse/DM-41542>`_)
- Added human-readable option to report summary dictionaries. (`DM-41606 <https://rubinobs.atlassian.net/browse/DM-41606>`_)
- Added a section to pipelines which allows the explicit declaration of which susbsets correspond to steps and the dimensions the step's quanta can be sharded with. (`DM-41650 <https://rubinobs.atlassian.net/browse/DM-41650>`_)
- The ``butler transfer-from-graph`` command now supports a ``--dry-run`` option to allow the transfer to run without updating the target butler. (`DM-42306 <https://rubinobs.atlassian.net/browse/DM-42306>`_)
- Added ``TaskMetadata.get_dict`` and ``set_dict`` methods.

  These provide a consistent way to assign and extract nested dictionaries from ``TaskMetadata``, ``lsst.daf.base.PropertySet``, and ``lsst.daf.base.PropertyList``. (`DM-42928 <https://rubinobs.atlassian.net/browse/DM-42928>`_)
- Added ``CachingLimitedButler`` as a new type of ``LimitedButler``.

  A ``CachingLimitedButler`` caches on both ``.put()`` and ``.get()``, and holds a single instance of the most recently used dataset type for that put/get.

  The dataset types which will be cached on put/get are controlled via the
  ``cache_on_put`` and ``cache_on_get`` attributes, respectively.

  By default, copies of the cached items are returned on ``get``, so that code is free to operate on data in-place.
  A ``no_copy_on_cache`` attribute also exists to tell the ``CachingLimitedButler`` not to return copies when it is known that the
  calling code can be trusted not to change values, e.g., when passing calibs to
  ``isrTask``. (`DM-43060 <https://rubinobs.atlassian.net/browse/DM-43060>`_)
- ``QuantumGraph`` generation now saves software stack versions in the graph's metadata. (`DM-43225 <https://rubinobs.atlassian.net/browse/DM-43225>`_)
- Added support for testing transient error recovery logic to the ``PipelineTask`` mock system. (`DM-43484 <https://rubinobs.atlassian.net/browse/DM-43484>`_)
- Added ``deferBinding`` attribute to ``Input`` connection, which allows us
  to have an input connection with the same dataset type as an output. (`DM-43572 <https://rubinobs.atlassian.net/browse/DM-43572>`_)


API Changes
-----------

- Deprecated various interfaces that have been obsoleted by ``PipelineGraph``.

  The most prominent deprecations are:

  - the ``Pipeline.toExpandedPipeline``, as well as iteration and task-label indexing for ``Pipeline``;
  - the ``PipelineDatasetTypes`` and ``TaskDatasetTypes`` classes;
  - the old ``GraphBuilder`` interface for building ``QuantumGraph`` objects. (`DM-40441 <https://rubinobs.atlassian.net/browse/DM-40441>`_)
- Modified the ``Instrument`` constructors to be class methods rather than static methods.
  This means that when you call ``Subclass.from_string()`` the returned instrument class is checked to make sure it is a subclass of ``Subclass`` and not just a subclass of ``Instrument``. (`DM-42636 <https://rubinobs.atlassian.net/browse/DM-42636>`_)


Bug Fixes
---------

- Fixed bug in pipeline mocking triggered by declaring a config as an input connection. (`DM-41191 <https://rubinobs.atlassian.net/browse/DM-41191>`_)
- Fixed bug in ``QuantumGraph`` generation triggered by an ``adjustQuantum`` that modifies input edges when prerequisite input edges are present on that quantum. (`DM-41486 <https://rubinobs.atlassian.net/browse/DM-41486>`_)
- Fixed bug in meta class compatibility between Python versions for ``DatasetQueryConstraints`` (`DM-41853 <https://rubinobs.atlassian.net/browse/DM-41853>`_)
- Fixed bug in ``DatasetTypeExecutionReport`` in which extra steps led to miscategorization.
  The "outputs" section of ``pipetask report`` should be correct now. (`DM-41898 <https://rubinobs.atlassian.net/browse/DM-41898>`_)
- Fixed a QG generation bug involving unusual combinations of dimensions and calibration datasets. (`DM-42301 <https://rubinobs.atlassian.net/browse/DM-42301>`_)
- Fixed an incorrect count of previously-successful quanta in ``QuantumGraphBuilder`` logging. (`DM-42737 <https://rubinobs.atlassian.net/browse/DM-42737>`_)
- Fixed component-dataset query bug in execution reports. (`DM-42954 <https://rubinobs.atlassian.net/browse/DM-42954>`_)
- Replaced failing ``QuantumGraph`` packages equality check with a weaker test. (`DM-43538 <https://rubinobs.atlassian.net/browse/DM-43538>`_)
- Propagated ``subsetCtrl`` into ``subset_from_labels`` within the ``subsetFromLabels`` pipeline method. (`DM-44341 <https://rubinobs.atlassian.net/browse/DM-44341>`_)


Other Changes and Additions
---------------------------

- Added workarounds for mypy errors in ``lsst.pipe.base.Struct`` and ``lsst.pipe.base.PipelineTask``. (`DM-34696 <https://rubinobs.atlassian.net/browse/DM-34696>`_)
- Dropped support for Pydantic 1.x. (`DM-42302 <https://rubinobs.atlassian.net/browse/DM-42302>`_)


An API Removal or Deprecation
-----------------------------

* Removed ``topLevelOnly`` parameter from ``TaskMetadata.names()``.
* Removed the ``saveMetadata`` configuration from ``PipelineTask``.
* Removed ``lsst.pipe.base.cmdLineTask.profile`` (use ``lsst.utils.timer.profile`` instead).
* Removed ``ButlerQuantumContext`` class. Use ``QuantumContext`` instead.
* Removed ``recontitutedDimensions`` parameter from ``QuantumNode.from_simple()`` (`DM-40150 <https://rubinobs.atlassian.net/browse/DM-40150>`_)


lsst-pipe-base v26.0.0 (2023-09-22)
===================================

New Features
------------

- Added system for obtaining data ID packer objects from the combination of an ``Instrument`` class and configuration. (`DM-31924 <https://rubinobs.atlassian.net/browse/DM-31924>`_)
- Added a ``PipelineGraph`` class that represents a Pipeline with all configuration overrides applied as a graph. (`DM-33027 <https://rubinobs.atlassian.net/browse/DM-33027>`_)
- Added new command ``butler transfer-from-graph`` to transfer results of execution with Quantum-backed butler. (`DM-33497 <https://rubinobs.atlassian.net/browse/DM-33497>`_)
- ``buildExecutionButler`` method now supports input graph with all dataset references resolved. (`DM-37582 <https://rubinobs.atlassian.net/browse/DM-37582>`_)
- Added convince methods to the Python api for Pipelines.
  These methods allow merging pipelines, adding labels to / removing labels from subsets, and finding subsets containing a specified label. (`DM-37655 <https://rubinobs.atlassian.net/browse/DM-37655>`_)
- An ``Instrument`` can now specify the dataset type definition that it would like to use for raw data.
  This can be done by setting the ``raw_definition`` class property to a tuple of the dataset type name, the dimensions to use for this dataset type, and the storage class name. (`DM-37950 <https://rubinobs.atlassian.net/browse/DM-37950>`_)
- Modified ``InMemoryDatasetHandle`` to allow it to be constructed with keyword arguments that will be converted to the relevant DataId. (`DM-38091 <https://rubinobs.atlassian.net/browse/DM-38091>`_)
- Modified ``InMemoryDatasetHandle`` to allow it to be configured to always deep copy the Python object on ``get()``. (`DM-38694 <https://rubinobs.atlassian.net/browse/DM-38694>`_)
- Revived bit-rotted support for "mocked" ``PipelineTask`` execution and moved it here (from ``ctrl_mpexec``). (`DM-38952 <https://rubinobs.atlassian.net/browse/DM-38952>`_)
- Formalized support for modifying connections in ``PipelineTaskConnections.__init__`` implementations.

  Connections can now be added, removed, or replaced with normal attribute syntax.
  Removing entries from e.g. ``self.inputs`` in ``__init__`` still works for backwards compatibility, but deleting attributes is generally preferred.
  The task dimensions can also be replaced or modified in place in ``__init__``. (`DM-38953 <https://rubinobs.atlassian.net/browse/DM-38953>`_)
- Added a method on ``PipelineTaskConfig`` objects named ``applyConfigOverrides``.
  This method is called by the system executing ``PipelineTask``\ s within a pipeline, and is passed the instrument and config overrides defined within the pipeline for that task. (`DM-39100 <https://rubinobs.atlassian.net/browse/DM-39100>`_)
- Add ``Instrument.make_default_dimension_packer`` to restore simple access to the default data ID packer for an instrument. (`DM-39453 <https://rubinobs.atlassian.net/browse/DM-39453>`_)
- The back-end to quantum graph loading has been optimized such that duplicate objects are not created in memory, but create shared references.
  This results in a large decrease in memory usage, and decrease in load times. (`DM-39582 <https://rubinobs.atlassian.net/browse/DM-39582>`_)
- * A new class ``ExecutionResources`` has been created to record the number of cores and memory that has been allocated for the execution of a quantum.
  * ``QuantumContext`` (newly renamed from ``ButlerQuantumContext``) now has a ``resources`` property that can be queried by a task in ``runQuantum``.
    This can be used to tell the task that it can use multiple cores or possibly should make a more efficient use of the available memory resources. (`DM-39661 <https://rubinobs.atlassian.net/browse/DM-39661>`_)
- Made it possible to deprecate ``PipelineTask`` connections. (`DM-39902 <https://rubinobs.atlassian.net/browse/DM-39902>`_)
- Parameters defined in a Pipeline can now be used within a config Python block as well as within config files loaded by a Pipeline. (`DM-40198 <https://rubinobs.atlassian.net/browse/DM-40198>`_)
- When looking up prerequisite inputs with skypix data IDs (e.g., reference catalogs) for a quantum whose data ID is not spatial, use the union of the spatial regions of the input and output datasets as a constraint.

  This keeps global sequence-point tasks from being given all such datasets in the input collections. (`DM-40243 <https://rubinobs.atlassian.net/browse/DM-40243>`_)
- Added support for init-input/output datasets in PipelineTask mocking. (`DM-40381 <https://rubinobs.atlassian.net/browse/DM-40381>`_)


API Changes
-----------

- Several changes to API to add support for ``QuantumBackedButler``:

  * Added a ``globalInitOutputRefs`` method to the ``QuantumGraph`` class which returns global per-graph output dataset references (e.g. for "packages" dataset type).
  * ``ButlerQuantumContext`` can work with either ``Butler`` or ``LimitedButler``.
    Its ``__init__`` method should not be used directly, instead one of the two new class methods should be used - ``from_full`` or ``from_limited``.
  * The ``ButlerQuantumContext.registry`` attribute was removed, and ``ButlerQuantumContext.dimensions`` has been added to hold the ``DimensionUniverse``.
  * The abstract method ``TaskFactory.makeTask`` was updated and simplified to accept ``TaskDef`` and ``LimitedButler``. (`DM-33497 <https://rubinobs.atlassian.net/browse/DM-33497>`_)
- * ``ButlerQuantumContext`` was updated to only need a ``LimitedButler``.
  * Factory methods ``from_full`` and ``from_limited`` were dropped, a constructor accepting a ``LimitedButler`` instance is now used to make instances. (`DM-37704 <https://rubinobs.atlassian.net/browse/DM-37704>`_)
- - Added method ``QuantumGraph.updateRun``.
    This new method updates run collection name and dataset IDs for all output and intermediate datasets in a graph, allowing the graph to be reused.
  - ``GraphBuilder.makeGraph`` method dropped the ``resolveRefs`` argument, the builder now always makes resolved references.
    The ``run`` argument is now required to be non-empty string. (`DM-38780 <https://rubinobs.atlassian.net/browse/DM-38780>`_)


Bug Fixes
---------

- Fixed a bug that led to valid storage class conversions being rejected when using execution butler. (`DM-38614 <https://rubinobs.atlassian.net/browse/DM-38614>`_)
- Fixed a bug related to checking component datasets in execution butler creation, introduced in `DM-38614 <https://rubinobs.atlassian.net/browse/DM-38614>`_. (`DM-38888 <https://rubinobs.atlassian.net/browse/DM-38888>`_)
- Fixed handling of storage classes in ``QuantumGraph`` generation.

  This could lead to a failure downstream in execution butler creation, and would likely have led to problems with Quantum-Backed Butler usage as well. (`DM-39198 <https://rubinobs.atlassian.net/browse/DM-39198>`_)
- Fixed a bug in ``QuantumGraph`` generation that could result in datasets from ``skip_existing_in`` collections being used as outputs, and another that prevented ``QuantumGraph`` generation when a ``skip_existing_in`` collection has some outputs from a failed quantum. (`DM-39672 <https://rubinobs.atlassian.net/browse/DM-39672>`_)
- Fixed a bug in quantum graph builder which resulted in missing datastore records for calibration datasets.
  This bug was causing failures for ``pipetask`` execution with quantum-backed butler. (`DM-40254 <https://rubinobs.atlassian.net/browse/DM-40254>`_)
- Ensured QuantumGraphs are built with datastore records for init-input datasets that might have been produced by another task in the pipeline, but will not be because all quanta for that task were skipped due to existing outputs. (`DM-40381 <https://rubinobs.atlassian.net/browse/DM-40381>`_)
- ``QuantumGraph.updateRun()`` method was fixed to update dataset ID in references which have their run collection changed. (`DM-40392 <https://rubinobs.atlassian.net/browse/DM-40392>`_)


Other Changes and Additions
---------------------------

- Modified the calling signature for the ``Task`` constructor such that only the ``config`` parameter can be positional.
  All other parameters must now be keyword parameters. (`DM-15325 <https://rubinobs.atlassian.net/browse/DM-15325>`_)
- The ``Struct`` class is now a subclass of ``SimpleNamespace``. (`DM-36649 <https://rubinobs.atlassian.net/browse/DM-36649>`_)
- The ``DuplicateOutputError`` logger now produces a more helpful error message. (`DM-38234 <https://rubinobs.atlassian.net/browse/DM-38234>`_)
- * Execution butler creation has been changed to use the ``DatasetRefs`` from the graph rather than creating new registry entries from the dataIDs.
    This is possible now that the graph is always created with resolved refs and ensures that provenance is consistent between the graph and the outputs.
  * This change to execution butler required that ``ButlerQuantumContext.put()`` no longer unresolves the graph ``DatasetRef`` (otherwise there would be a dataset ID mismatch).
    This results in the dataset always using the output run defined in the graph even if the Butler was created with a different default run. (`DM-38779 <https://rubinobs.atlassian.net/browse/DM-38779>`_)
- Stopped sorting Pipeline elements on read.

  Ordering specified in pipeline files is now preserved instead. (`DM-38953 <https://rubinobs.atlassian.net/browse/DM-38953>`_)
- Loosened documentation of ``QuantumGraph.inputQuanta`` and ``outputQuanta``.
  They are not guaranteed to be (and currently are not) lists, so the new documentation describes them as iterables.

  Documented ``universe`` constructor parameter to ``QuantumGraph``.

  Brought ``QuantumGraph`` property docs in line with DM standards.


An API Removal or Deprecation
-----------------------------

- * Removed deprecated kwargs parameter from in-memory equivalent dataset handle.
  * Removed deprecated ``pipe_base`` ``timer`` module (it was moved to ``utils``).
  * Removed the warning from deprecated ``PipelineIR._read_imports`` and replaced with a raise.
  * Removed the warning from deprecated ``Pipeline._parse_file_specifier`` and replaced with a raise.
  * Removed deprecated methods from ``TaskMetadata``. (`DM-37534 <https://rubinobs.atlassian.net/browse/DM-37534>`_)
- - The ``PipelineTaskConfig.saveMetadata`` field is now deprecated and will be removed after v26.
    Its value is ignored and task metadata is always saved.
  - The ``ResourceConfig`` class has been removed; it was never used. (`DM-39377 <https://rubinobs.atlassian.net/browse/DM-39377>`_)
- Deprecated the ``reconstituteDimensions`` argument from ``QuantumNode.from_simple`` (`DM-39582 <https://rubinobs.atlassian.net/browse/DM-39582>`_)
- ``ButlerQuantumContext`` has been renamed to ``QuantumContext``.
  This reflects the additional functionality it now has. (`DM-39661 <https://rubinobs.atlassian.net/browse/DM-39661>`_)
- Removed support for reading quantum graphs in pickle format. (`DM-40032 <https://rubinobs.atlassian.net/browse/DM-40032>`_)


lsst-pipe-base v25.0.0 (2023-02-28)
===================================

This is the first release without any support for the Generation 2 middleware.

New Features
------------

- Added ``PipelineStepTester`` class, to enable testing that multi-step pipelines are able to run without error. (`DM-33779 <https://rubinobs.atlassian.net/browse/DM-33779>`_)
- ``QuantumGraph`` now saves the ``DimensionUniverse`` it was created with when it is persisted. This removes the need
  to explicitly pass the ``DimensionUniverse`` when loading a saved graph. (`DM-35082 <https://rubinobs.atlassian.net/browse/DM-35082>`_)
- * Added support for transferring files into execution butler. (`DM-35494 <https://rubinobs.atlassian.net/browse/DM-35494>`_)
- A new class ``InMemoryDatasetHandle`` is now available.
  This class provides a variant of ``lsst.daf.butler.DeferredDatasetHandle`` that does not require a butler and lets you store your in-memory objects in something that looks like one and so can be passed to ``Task.run()`` methods that expect to be able to do deferred loading. (`DM-35741 <https://rubinobs.atlassian.net/browse/DM-35741>`_)
- * Add unit test to cover the new ``getNumberOfQuantaForTask`` method.
  * Add graph interface, ``getNumberOfQuantaForTask``, to determine number of quanta associated with a given ``taskDef``.
  * Modifications to ``getQuantaForTask`` to support showing added additional quanta information in the logger. (`DM-36145 <https://rubinobs.atlassian.net/browse/DM-36145>`_)
- Allow ``PipelineTasks`` to provide defaults for the ``--dataset-query-constraints`` option for the ``pipetask`` tool. (`DM-37786 <https://rubinobs.atlassian.net/browse/DM-37786>`_)


API Changes
-----------

- ``ButlerQuantumContext.get`` method can accept `None` as a reference and returns `None` as a result object. (`DM-35752 <https://rubinobs.atlassian.net/browse/DM-35752>`_)
- ``GraphBuilder.makeGraph`` method adds ``bind`` parameter for bind values to use with the user expression. (`DM-36487 <https://rubinobs.atlassian.net/browse/DM-36487>`_)
- ``InMemoryDatasetHandle`` now supports storage class conversion on ``get()``. (`DM-4551 <https://rubinobs.atlassian.net/browse/DM-4551>`_)


Bug Fixes
---------

- ``lsst.pipe.base.testUtils.makeQuantum`` no longer crashes if given a connection that is set to a dataset component. (`DM-35721 <https://rubinobs.atlassian.net/browse/DM-35721>`_)
- Ensure ``QuantumGraphs`` are given a ``DimensionUniverse`` at construction.

  This fixes a mostly-spurious dimension universe inconsistency warning when reading QuantumGraphs, introduced on `DM-35082 <https://rubinobs.atlassian.net/browse/DM-35082>`_. (`DM-35681 <https://rubinobs.atlassian.net/browse/DM-35681>`_)
- Fixed an error message that says that repository state has changed during ``QuantumGraph`` generation when init input datasets are just missing. (`DM-37786 <https://rubinobs.atlassian.net/browse/DM-37786>`_)


Other Changes and Additions
---------------------------

- Make diagnostic logging for empty ``QuantumGraphs`` harder to ignore.

  Log messages have been upgraded from ``WARNING`` to ``FATAL``, and an exception traceback that tends to hide them has been removed. (`DM-36360 <https://rubinobs.atlassian.net/browse/DM-36360>`_)


An API Removal or Deprecation
-----------------------------

- Removed the ``Task.getSchemaCatalogs`` and ``Task.getAllSchemaCatalogs`` APIs.
  These were used by ``CmdLineTask`` but are no longer used in the current middleware. (`DM-2850 <https://rubinobs.atlassian.net/browse/DM-2850>`_)
- Relocated ``lsst.pipe.base.cmdLineTask.profile`` to ``lsst.utils.timer.profile``.
  This was relocated as part of the Gen2 removal that includes the removal of ``CmdLineTask``. (`DM-35697 <https://rubinobs.atlassian.net/browse/DM-35697>`_)
- * ``ArgumentParser``, ``CmdLineTask``, and ``TaskRunner`` classes have been removed and associated gen2 documentation.
  * The ``PipelineIR.from_file()`` method has been removed.
  * The ``getTaskLogger`` function has been removed. (`DM-35917 <https://rubinobs.atlassian.net/browse/DM-35917>`_)
- Replaced ``CmdLineTask`` and ``ArgumentParser`` with non-functioning stubs, disabling all Gen2 functionality.
  A deprecation message is now issued but the classes do nothing. (`DM-35675 <https://rubinobs.atlassian.net/browse/DM-35675>`_)


lsst-pipe-base v24.0.0 (2022-08-26)
===================================

New Features
------------

- Add the ability for user control over dataset constraints in `~lsst.pipe.base.QuantumGraph` creation. (`DM-31769 <https://rubinobs.atlassian.net/browse/DM-31769>`_)
- Builds using ``setuptools`` now calculate versions from the Git repository, including the use of alpha releases for those associated with weekly tags. (`DM-32408 <https://rubinobs.atlassian.net/browse/DM-32408>`_)
- Improve diagnostics for empty `~lsst.pipe.base.QuantumGraph`. (`DM-32459 <https://rubinobs.atlassian.net/browse/DM-32459>`_)
- A new class has been written for handling `~lsst.pipe.base.Task` metadata.
  `lsst.pipe.base.TaskMetadata` will in future become the default metadata class for `~lsst.pipe.base.Task`, replacing ``lsst.daf.base.PropertySet``.
  The new metadata class is not yet enabled by default. (`DM-32682 <https://rubinobs.atlassian.net/browse/DM-32682>`_)
- * Add ``TaskMetadata.to_dict()`` method (this is now used by the ``lsst.daf.base.PropertySet.from_mapping()`` method and triggered by the Butler if type conversion is needed).
  * Use the existing metadata storage class definition if one already exists in a repository.
  * Switch `~lsst.pipe.base.Task` to use `~lsst.pipe.base.TaskMetadata` for storing task metadata, rather than ``lsst.daf.base.PropertySet``.
    This removes a C++ dependency from the middleware. (`DM-33155 <https://rubinobs.atlassian.net/browse/DM-33155>`_)
- * Added `lsst.pipe.base.Instrument` to represent an instrument in Butler registry.
  * Added ``butler register-instrument`` command (relocated from ``obs_base``).
  * Added a formatter for ``pex_config`` `~lsst.pex.config.Config` objects. (`DM-34105 <https://rubinobs.atlassian.net/browse/DM-34105>`_)


Bug Fixes
---------

- Fixed a bug where imported pipeline parameters were taking preference over "top-level" preferences (`DM-32080 <https://rubinobs.atlassian.net/browse/DM-32080>`_)


Other Changes and Additions
---------------------------

- If a `~lsst.pipe.base.PipelineTask` has connections that have a different storage class for a dataset type than the one defined in registry, this will now be allowed if the  storage classes are compatible.
  The `~lsst.pipe.base.Task` ``run()`` method will be given the Python type it expects and can return the Python type it has declared it returns.
  The Butler will do the type conversion automatically. (`DM-33303 <https://rubinobs.atlassian.net/browse/DM-33303>`_)
- Topological sorting of pipelines on write has been disabled; the order in which the pipeline tasks were read/added is preserved instead.
  This makes it unnecessary to import all tasks referenced by the pipeline in order to write it. (`DM-34155 <https://rubinobs.atlassian.net/browse/DM-34155>`_)


lsst-pipe-base v23.0.1 (2022-02-02)
===================================

Miscellaneous Changes of Minor Interest
---------------------------------------

- Execution butler creation time has been reduced significantly by avoiding unnecessary checks for existence of files in the datastore. (`DM-33345 <https://rubinobs.atlassian.net/browse/DM-33345>`_)


lsst-pipe-base v23.0.0 (2021-12-10)
===================================

New Features
------------

- Added a new facility for creating "lightweight" (execution) butlers that pre-fills a local SQLite registry. This can allow a pipeline to be executed without talking to the main registry. (`DM-28646 <https://rubinobs.atlassian.net/browse/DM-28646>`_)
- Allow ``PipelineTasks`` inputs and outputs to be optional under certain conditions, so tasks with no work to do can be skipped without blocking downstream tasks from running. (`DM-30649 <https://rubinobs.atlassian.net/browse/DM-30649>`_)
- Log diagnostic information when QuantumGraphs are empty because the initial query yielded no results.

  At present, these diagnostics only cover missing input datasets, which is a common way to get an empty QuantumGraph, but not the only way. (`DM-31583 <https://rubinobs.atlassian.net/browse/DM-31583>`_)


API Changes
-----------

- ``GraphBuilder`` constructor boolean argument ``skipExisting`` is replaced with
  ``skipExistingIn`` which accepts collections to check for existing quantum
  outputs. (`DM-27492 <https://rubinobs.atlassian.net/browse/DM-27492>`_)


Other Changes and Additions
---------------------------

- The logger associated with ``Task`` is now derived from a Python `logging.Logger` and not `lsst.log.Log`.
  This logger includes a new ``verbose()`` log method as an intermediate between ``INFO`` and ``DEBUG``. (`DM-30301 <https://rubinobs.atlassian.net/browse/DM-30301>`_)
- Added metadata to QuantumGraphs. This changed the on disk save format, but is backwards compatible with graphs saved with previous versions of the QuantumGraph code. (`DM-30702 <https://rubinobs.atlassian.net/browse/DM-30702>`_)
- All Doxygen documentation has been removed and replaced by Sphinx. (`DM-23330 <https://rubinobs.atlassian.net/browse/DM-23330>`_)
- New documentation on writing pipelines has been added. (`DM-27416 <https://rubinobs.atlassian.net/browse/DM-27416>`_)


lsst-pipe-base v22.0 (2021-04-01)
=================================

New Features
------------

* Add ways to test a PipelineTask's init inputs/outputs [DM-23156]
* Pipelines can now support URIs [DM-28036]
* Graph files can now be loaded and saved via URIs [DM-27682]
* A new format for saving graphs has been developed (with a ``.qgraph`` extension). This format supports the ability to read a subset of a graph from an object store. [DM-27784]
* Graph building with a pipeline that specifies an instrument no longer needs an explicit instrument to be given. [DM-27985]
* A ``parameters`` section has been added to pipeline definitions. [DM-27633]
