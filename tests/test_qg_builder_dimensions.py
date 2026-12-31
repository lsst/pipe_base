# This file is part of pipe_base.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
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
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import logging
import unittest
import unittest.mock

import astropy.table
import astropy.time
import astropy.units as u

import lsst.utils.tests
from lsst.daf.butler import Butler, CollectionType, DataCoordinate, DatasetType, Timespan
from lsst.daf.butler.queries import Query
from lsst.daf.butler.tests.utils import create_populated_sqlite_registry
from lsst.pipe.base import PipelineGraph
from lsst.pipe.base.all_dimensions_quantum_graph_builder import (
    AllDimensionsQuantumGraphBuilder,
    DatasetQueryConstraintVariant,
)
from lsst.pipe.base.tests.mocks import (
    DynamicConnectionConfig,
    DynamicTestPipelineTask,
    DynamicTestPipelineTaskConfig,
)
from lsst.pipe.base.tests.mocks._pipeline_task import DynamicTestPipelineTaskConnections
from lsst.resources import ResourcePath
from lsst.sphgeom import RangeSet

_LOG = logging.getLogger(__name__)


class TemporalBoundsConnections(DynamicTestPipelineTaskConnections, dimensions=()):
    """Connections of a task whose quanta last as long as their images."""

    def getTemporalBoundsConnections(self):
        return ["image"]


class TemporalBoundsConfig(DynamicTestPipelineTaskConfig, pipelineConnections=TemporalBoundsConnections):
    """Configuration for `TemporalBoundsTask`."""


class TemporalBoundsTask(DynamicTestPipelineTask):
    """A task whose quanta last as long as their images."""

    ConfigClass = TemporalBoundsConfig


class AllDimensionsQuantumGraphBuilderTestCase(unittest.TestCase):
    """Tests for AllDimensionsQuantumGraphBuilder with various interesting
    combinations of dimensions.
    """

    @staticmethod
    def make_butler() -> Butler:
        DATA_ROOT = ResourcePath("resource://lsst.daf.butler/tests/registry_data", forceDirectory=True)
        return create_populated_sqlite_registry(
            *[DATA_ROOT.join(filename) for filename in ("base.yaml", "spatial.yaml")]
        )

    def setUp(self):
        self.butler = self.make_butler()
        self.enterContext(self.butler)

    def tearDown(self):
        del self.butler
        return super().tearDown()

    def test_one_to_one(self) -> None:
        """Test building a QG with a single task whose inputs and outputs and
        quanta all have the same dimensions.
        """
        config = DynamicTestPipelineTaskConfig()
        config.dimensions = ["visit", "detector"]
        config.inputs["i1"] = DynamicConnectionConfig(
            dataset_type_name="d1", dimensions=["visit", "detector"]
        )
        config.outputs["o2"] = DynamicConnectionConfig(
            dataset_type_name="d2", dimensions=["visit", "detector"]
        )
        pipeline_graph = PipelineGraph(universe=self.butler.dimensions)
        pipeline_graph.add_task("t1", DynamicTestPipelineTask, config=config)
        pipeline_graph.resolve(self.butler.registry)
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        quanta = qg.quanta_by_task["t1"]
        self.assertEqual(len(quanta), 8)  # 2 visits x 4 detectors

    def test_dataset_constraint_order(self) -> None:
        """Test that the dataset types of the constraint are joined in a fixed
        order, with those last that have a dimension few others have, because
        the time of the query can depend on it.
        """
        config = DynamicTestPipelineTaskConfig()
        config.dimensions = ["visit", "detector"]
        names = [f"d{i}" for i in range(8)]
        for name in names:
            config.inputs[name] = DynamicConnectionConfig(
                dataset_type_name=name, dimensions=["visit", "detector"]
            )
        config.inputs["a"] = DynamicConnectionConfig(
            dataset_type_name="a", dimensions=["exposure", "detector"], multiple=True
        )
        config.inputs["b"] = DynamicConnectionConfig(dataset_type_name="b", dimensions=["visit"])
        names = ["b", *names, "a"]
        pipeline_graph = PipelineGraph(universe=self.butler.dimensions)
        pipeline_graph.add_task("t1", DynamicTestPipelineTask, config=config)
        pipeline_graph.resolve(self.butler.registry)
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
        )
        with unittest.mock.patch.object(
            Query, "join_dataset_search", autospec=True, side_effect=Query.join_dataset_search
        ) as join:
            builder.finish(attach_datastore_records=False)
        joined = [call.args[1] for call in join.call_args_list if isinstance(call.args[1], str)]
        self.assertEqual(joined[: len(names)], names)

    def test_temporal_bounds_connections(self) -> None:
        """Test that a calibration is found for the whole timespan of a
        quantum that includes those of its images.
        """
        registry = self.butler.registry
        with self.butler.query() as query:
            (visit,) = query.dimension_records("visit").where(instrument="Cam1", visit=1)
            (vdr,) = query.dimension_records("visit_detector_region").where(
                instrument="Cam1", visit=1, detector=1
            )
        # A visit with two exposures, and a record that has the timespan of the
        # first one.
        start = astropy.time.Time("2026-01-01T00:00:00", scale="tai", format="isot")
        timespans = [Timespan(start + i * u.min, start + (i + 0.5) * u.min) for i in range(2)]
        registry.insertDimensionData("group", *[{"instrument": "Cam1", "name": str(i)} for i in range(2)])
        registry.insertDimensionData(
            "exposure",
            *[
                {
                    "instrument": "Cam1",
                    "id": 100 + i,
                    "obs_id": f"e{i}",
                    "physical_filter": visit.physical_filter,
                    "group": str(i),
                    "day_obs": visit.day_obs,
                    "timespan": timespan,
                }
                for i, timespan in enumerate(timespans)
            ],
        )
        registry.insertDimensionData(
            "visit", visit.toDict() | {"id": 10, "name": "10", "timespan": timespans[0]}
        )
        registry.insertDimensionData(
            "visit_definition", *[{"instrument": "Cam1", "visit": 10, "exposure": 100 + i} for i in range(2)]
        )
        registry.insertDimensionData(
            "visit_detector_region",
            {"instrument": "Cam1", "visit": 10, "detector": 1, "region": vdr.region},
        )
        # A bias that is only valid for the second exposure.
        image = DatasetType(
            "image", ["exposure", "detector"], "_mock_StructuredDataDict", universe=self.butler.dimensions
        )
        bias = DatasetType(
            "bias_t",
            ["instrument", "detector"],
            "_mock_StructuredDataDict",
            universe=self.butler.dimensions,
            isCalibration=True,
        )
        registry.registerDatasetType(image)
        registry.registerDatasetType(bias)
        self.butler.collections.register("in")
        self.butler.collections.register("calib_run")
        self.butler.collections.register("calib", CollectionType.CALIBRATION)
        registry.insertDatasets(
            image, [{"instrument": "Cam1", "detector": 1, "exposure": 100 + i} for i in range(2)], run="in"
        )
        refs = registry.insertDatasets(bias, [{"instrument": "Cam1", "detector": 1}], run="calib_run")
        registry.certify("calib", refs, timespans[1])

        config = TemporalBoundsConfig()
        config.dimensions = ["visit", "detector"]
        config.inputs["image"] = DynamicConnectionConfig(
            dataset_type_name="image", dimensions=["exposure", "detector"], multiple=True
        )
        config.prerequisite_inputs["bias"] = DynamicConnectionConfig(
            dataset_type_name="bias_t", dimensions=["instrument", "detector"], is_calibration=True, minimum=0
        )
        config.outputs["out"] = DynamicConnectionConfig(
            dataset_type_name="out", dimensions=["visit", "detector"]
        )
        pipeline_graph = PipelineGraph(universe=self.butler.dimensions)
        pipeline_graph.add_task("t1", TemporalBoundsTask, config=config)
        components = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            where="instrument = 'Cam1' AND visit = 10",
            input_collections=["calib", "in"],
            output_run="out_run",
        ).finish(attach_datastore_records=False)
        (quantum,) = components.quantum_datasets.values()
        self.assertEqual([dataset.dataset_id for dataset in quantum.inputs["bias"]], [refs[0].id])

    def test_no_work_message(self) -> None:
        """Test that the advice to use a query constraint is only given for a
        task whose inputs can be constrained.
        """
        first = DynamicTestPipelineTaskConfig()
        first.dimensions = ["visit", "detector"]
        first.inputs["i1"] = DynamicConnectionConfig(dataset_type_name="d1", dimensions=["visit", "detector"])
        first.outputs["o2"] = DynamicConnectionConfig(
            dataset_type_name="d2", dimensions=["visit", "detector"]
        )
        # There are four detectors, so no quantum has enough inputs.
        for name, input_name, advice in (("overall", "d1", True), ("intermediate", "d2", False)):
            with self.subTest(name=name):
                second = DynamicTestPipelineTaskConfig()
                second.dimensions = ["visit"]
                second.inputs["i"] = DynamicConnectionConfig(
                    dataset_type_name=input_name, dimensions=["visit", "detector"], multiple=True, minimum=5
                )
                pipeline_graph = PipelineGraph(universe=self.butler.dimensions)
                pipeline_graph.add_task("t1", DynamicTestPipelineTask, config=first)
                pipeline_graph.add_task("t2", DynamicTestPipelineTask, config=second)
                pipeline_graph.resolve(self.butler.registry)
                if name == "overall":
                    self._insert_overall_inputs(pipeline_graph)
                builder = AllDimensionsQuantumGraphBuilder(
                    pipeline_graph,
                    self.butler,
                    input_collections=["c1"],
                    output_run="c2",
                )
                with self.assertLogs("lsst.pipe.base", level=logging.WARNING) as cm:
                    builder.finish(attach_datastore_records=False)
                (message,) = [m for m in cm.output if "More than half of t2 quanta" in m]
                self.assertEqual("A query constraint on one of ['d1']" in message, advice)
                self.assertNotIn("None", message)

    def test_patch_to_hpx_to_global(self) -> None:
        """Test building a QG with patch inputs and a hierarchy of healpix
        outputs and a final global step.
        """
        pipeline_graph = self._make_hpx_pipeline_graph(
            patch_to_hpx8_and_hpx11=True,
            hpx8_to_hpx5=True,
            hpx5_to_global=True,
        )
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        self.assertEqual(len(qg.quanta_by_task["patch_to_hpx8_and_hpx11"]), 22)
        self.assertEqual(len(qg.quanta_by_task["hpx8_to_hpx5"]), 2)
        self.assertEqual(len(qg.quanta_by_task["hpx5_to_global"]), 1)

    def test_patch_to_hpx_to_instrument(self) -> None:
        """Test building a QG with patch inputs and a hierarchy of healpix
        outputs and a final per-instrument step.
        """
        pipeline_graph = self._make_hpx_pipeline_graph(
            patch_to_hpx8_and_hpx11=True,
            hpx8_to_hpx5=True,
            hpx5_to_instrument=True,
        )
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        self.assertEqual(len(qg.quanta_by_task["patch_to_hpx8_and_hpx11"]), 22)
        self.assertEqual(len(qg.quanta_by_task["hpx8_to_hpx5"]), 2)
        self.assertEqual(len(qg.quanta_by_task["hpx5_to_instrument"]), 1)

    def test_hpx_to_global_dataset_constraint(self) -> None:
        """Test building a QG with healpix inputs and a hierarchy of healpix
        outputs and a final global step, with the healpix input used as a
        dataset constraint (i.e. the default behavior).
        """
        pipeline_graph = self._make_hpx_pipeline_graph(
            hpx8_to_hpx5=True,
            hpx5_to_global=True,
        )
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        self.assertEqual(len(qg.quanta_by_task["hpx8_to_hpx5"]), 2)
        self.assertEqual(len(qg.quanta_by_task["hpx5_to_global"]), 1)

    @unittest.expectedFailure
    def test_hpx_to_global_where_constraint(self) -> None:
        """Test building a QG with healpix inputs and a hierarchy of healpix
        outputs and a final global step, with a 'where' constraint instead of
        a dataset constraint.

        It would be nice for this to work, but we do not currently expect it to
        given the limitations of the butler query system.
        """
        pipeline_graph = self._make_hpx_pipeline_graph(
            hpx8_to_hpx5=True,
            hpx5_to_global=True,
        )
        self._insert_overall_inputs(pipeline_graph)
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
            dataset_query_constraint=DatasetQueryConstraintVariant.OFF,
            where="healpix5 IN (4864, 4522)",
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        self.assertEqual(len(qg.quanta_by_task["hpx8_to_hpx5"]), 2)
        self.assertEqual(len(qg.quanta_by_task["hpx5_to_global"]), 1)

    def test_hpx_to_global_data_id_table(self) -> None:
        """Test building a QG with healpix inputs and a hierarchy of healpix
        outputs and a final global step, with healpix IDs provided via a data
        ID table.
        """
        pipeline_graph = self._make_hpx_pipeline_graph(
            hpx8_to_hpx5=True,
            hpx5_to_global=True,
        )
        self._insert_overall_inputs(pipeline_graph)
        tbl = astropy.table.Table(rows=[(4864,), (4522,)], names=["healpix5"])
        builder = AllDimensionsQuantumGraphBuilder(
            pipeline_graph,
            self.butler,
            input_collections=["c1"],
            output_run="c2",
            dataset_query_constraint=DatasetQueryConstraintVariant.OFF,
            data_id_tables=[tbl],
        )
        qg = builder.finish(attach_datastore_records=False).assemble()
        self.assertEqual(len(qg.quanta_by_task["hpx8_to_hpx5"]), 2)
        self.assertEqual(len(qg.quanta_by_task["hpx5_to_global"]), 1)

    def _make_hpx_pipeline_graph(
        self,
        *,
        patch_to_hpx8_and_hpx11: bool = False,
        hpx8_to_hpx5: bool = False,
        hpx5_to_global=False,
        hpx5_to_instrument: bool = False,
    ) -> PipelineGraph:
        """Generate a pipeline graph with tasks that use healpix dimensions
        in various ways.
        """
        pipeline_graph = PipelineGraph(universe=self.butler.dimensions)
        if patch_to_hpx8_and_hpx11:
            config = DynamicTestPipelineTaskConfig()
            config.dimensions = {"healpix8"}
            config.inputs["i1"] = DynamicConnectionConfig(
                dataset_type_name="patch_dataset",
                dimensions={"patch"},
                multiple=True,
            )
            config.outputs["o1"] = DynamicConnectionConfig(
                dataset_type_name="hpx11_dataset",
                dimensions={"healpix11"},
                multiple=True,
            )
            config.outputs["o2"] = DynamicConnectionConfig(
                dataset_type_name="hpx8_dataset",
                dimensions={"healpix8"},
            )
            pipeline_graph.add_task("patch_to_hpx8_and_hpx11", DynamicTestPipelineTask, config=config)
        if hpx8_to_hpx5:
            config = DynamicTestPipelineTaskConfig()
            config.dimensions = {"healpix5"}
            config.inputs["i1"] = DynamicConnectionConfig(
                dataset_type_name="hpx8_dataset",
                dimensions={"healpix8"},
                multiple=True,
            )
            config.outputs["o1"] = DynamicConnectionConfig(
                dataset_type_name="hpx5_dataset",
                dimensions={"healpix5"},
            )
            pipeline_graph.add_task("hpx8_to_hpx5", DynamicTestPipelineTask, config=config)
        if hpx5_to_global:
            config = DynamicTestPipelineTaskConfig()
            config.dimensions = {}
            config.inputs["i1"] = DynamicConnectionConfig(
                dataset_type_name="hpx5_dataset",
                dimensions={"healpix5"},
                multiple=True,
            )
            config.outputs["o1"] = DynamicConnectionConfig(
                dataset_type_name="global_dataset",
                dimensions={},
            )
            pipeline_graph.add_task("hpx5_to_global", DynamicTestPipelineTask, config=config)
        if hpx5_to_instrument:
            config = DynamicTestPipelineTaskConfig()
            config.dimensions = {"instrument"}
            config.inputs["i1"] = DynamicConnectionConfig(
                dataset_type_name="hpx5_dataset",
                dimensions={"healpix5"},
                multiple=True,
            )
            config.outputs["o1"] = DynamicConnectionConfig(
                dataset_type_name="instrument_dataset",
                dimensions={"instrument"},
            )
            pipeline_graph.add_task("hpx5_to_instrument", DynamicTestPipelineTask, config=config)
        pipeline_graph.resolve(self.butler.registry)
        return pipeline_graph

    def _insert_overall_inputs(self, pipeline_graph: PipelineGraph) -> None:
        """Insert overall-input datasets for a pipeline graph."""
        self.butler.collections.register("c1")
        for _, node in pipeline_graph.iter_overall_inputs():
            self.butler.registry.registerDatasetType(node.dataset_type)
            if node.dimensions.skypix:
                if len(node.dimensions) == 1:
                    (skypix_name,) = node.dimensions.skypix
                    pixelization = node.dimensions.universe.skypix_dimensions[skypix_name].pixelization
                    ranges = RangeSet()
                    for patch_record in self.butler.query_dimension_records("patch"):
                        ranges |= pixelization.envelope(patch_record.region)
                    data_ids = []
                    for begin, end in ranges:
                        for index in range(begin, end):
                            data_ids.append(DataCoordinate.from_required_values(node.dimensions, (index,)))
                else:
                    raise NotImplementedError(
                        "Can only generate data IDs for queryable dimensions and isolated skypix."
                    )
            else:
                data_ids = self.butler.query_data_ids(node.dimensions, explain=False)
            self.butler.registry.insertDatasets(node.dataset_type, data_ids, run="c1")


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
