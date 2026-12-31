# This file is part of pipe_base.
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

"""Simple unit test for Pipeline."""

import math
import os
import pickle
import textwrap
import unittest

import lsst.utils.tests
from lsst.pipe.base import LabelSpecifier, Pipeline, TaskDef
from lsst.pipe.base.pipelineIR import LabeledSubset
from lsst.pipe.base.tests.simpleQGraph import AddTask, makeSimplePipeline

# Find where the test pipelines exist and store it in an environment variable.
os.environ["TESTDIR"] = os.path.dirname(__file__)


class PipelineTestCase(unittest.TestCase):
    """A test case for TaskDef and Pipeline."""

    def testTaskDef(self):
        """Tests for TaskDef structure."""
        task1 = TaskDef(taskClass=AddTask, config=AddTask.ConfigClass())
        self.assertIn("Add", task1.taskName)
        self.assertIsInstance(task1.config, AddTask.ConfigClass)
        self.assertIsNotNone(task1.taskClass)
        self.assertEqual(task1.label, "add_task")
        task1a = pickle.loads(pickle.dumps(task1))
        self.assertEqual(task1, task1a)

    def testEmpty(self):
        """Creating empty pipeline."""
        pipeline = Pipeline("test")
        self.assertEqual(len(pipeline), 0)

    def testInitial(self):
        """Testing constructor with initial data."""
        pipeline = makeSimplePipeline(2)
        self.assertEqual(len(pipeline), 2)
        pipeline_graph = pipeline.to_graph()
        pipeline_graph.sort()
        task_nodes = list(pipeline_graph.tasks.values())
        self.assertEqual(task_nodes[0].task_class, AddTask)
        self.assertEqual(task_nodes[1].task_class, AddTask)
        self.assertEqual(task_nodes[0].label, "task0")
        self.assertEqual(task_nodes[1].label, "task1")
        self.assertEqual(pipeline.task_labels, {"task0", "task1"})

    def testModifySubset(self):
        pipeline = makeSimplePipeline(2)

        # Test adding labels.
        with self.assertRaises(ValueError):
            pipeline.addLabelToSubset("test", "new_label")
        pipeline._pipelineIR.labeled_subsets["test"] = LabeledSubset("test", set(), None)
        with self.assertRaises(ValueError):
            pipeline.addLabelToSubset("test", "missing_label")
        pipeline.addLabelToSubset("test", "task0")
        self.assertEqual(pipeline._pipelineIR.labeled_subsets["test"].subset, {"task0"})

        # Test removing labels.
        with self.assertRaises(ValueError):
            pipeline.addLabelToSubset("missing_subset", "task0")
        with self.assertRaises(ValueError):
            pipeline.addLabelToSubset("test", "missing_label")
        pipeline.removeLabelFromSubset("test", "task0")
        self.assertEqual(pipeline._pipelineIR.labeled_subsets["test"].subset, set())

        # Test creating new labeled subsets.
        with self.assertRaises(ValueError):
            # missing task label
            pipeline.addLabeledSubset("newSubset", "test description", {"missing_task_label"})
        with self.assertRaises(ValueError):
            # duplicate labeled subset
            pipeline.addLabeledSubset("test", "test description", {"missing_task_label"})

        taskLabels = {"task0", "task1"}
        pipeline.addLabeledSubset("newSubset", "test description", taskLabels)

        # verify using the subset property interface
        self.assertEqual(pipeline.subsets["newSubset"], taskLabels)

        # Test removing labeled subsets
        with self.assertRaises(ValueError):
            pipeline.removeLabeledSubset("missing_subset")

        pipeline.removeLabeledSubset("newSubset")
        self.assertNotIn("newSubset", pipeline.subsets.keys())

        pipeline.addLabeledSubset("testSubset", "Test subset description", taskLabels)
        taskSubset = {"task0"}
        pipelineDrop = pipeline.subsetFromLabels(LabelSpecifier(taskSubset), pipeline.PipelineSubsetCtrl.DROP)
        pipelineEdit = pipeline.subsetFromLabels(LabelSpecifier(taskSubset), pipeline.PipelineSubsetCtrl.EDIT)

        # Test subsetting from labels
        self.assertNotIn(taskLabels - taskSubset, set(pipelineDrop.task_labels))
        self.assertNotIn("testSubset", pipelineDrop.subsets.keys())
        self.assertNotIn(taskLabels - taskSubset, set(pipelineEdit.task_labels))
        self.assertIn("testSubset", pipelineEdit.subsets.keys())
        self.assertEqual(pipelineEdit.subsets["testSubset"], taskSubset)

    def testMergingPipelines(self):
        pipeline1 = makeSimplePipeline(2)
        pipeline2 = makeSimplePipeline(4)
        pipeline2.removeTask("task0")
        pipeline2.removeTask("task1")

        pipeline1.mergePipeline(pipeline2)
        self.assertEqual(pipeline1._pipelineIR.tasks.keys(), {"task0", "task1", "task2", "task3"})

    def testFindingSubset(self):
        pipeline = makeSimplePipeline(2)
        pipeline._pipelineIR.labeled_subsets["test1"] = LabeledSubset("test1", set(), None)
        pipeline._pipelineIR.labeled_subsets["test2"] = LabeledSubset("test2", set(), None)
        pipeline._pipelineIR.labeled_subsets["test3"] = LabeledSubset("test3", set(), None)

        pipeline.addLabelToSubset("test1", "task0")
        pipeline.addLabelToSubset("test3", "task0")

        with self.assertRaises(ValueError):
            pipeline.findSubsetsWithLabel("missing_label")

        self.assertEqual(pipeline.findSubsetsWithLabel("task0"), {"test1", "test3"})

    def testParameters(self):
        """Test that parameters can be set and used to format."""
        pipeline_str = textwrap.dedent(
            """
            description: Test Pipeline
            parameters:
               testValue: 5
            tasks:
              add:
                class: test_pipeline.AddTask
                config:
                  addend: parameters.testValue
        """
        )
        # verify that parameters are used in expanding a pipeline
        pipeline = Pipeline.fromString(pipeline_str)
        pipeline_graph = pipeline.to_graph()
        self.assertEqual(pipeline_graph.tasks["add"].config.addend, 5)

        # verify that a parameter can be overridden on the "command line"
        pipeline.addConfigOverride("parameters", "testValue", 14)
        pipeline_graph = pipeline.to_graph()
        self.assertEqual(pipeline_graph.tasks["add"].config.addend, 14)

        # verify that parameters does not support files or python overrides
        with self.assertRaises(ValueError):
            pipeline.addConfigFile("parameters", "fakeFile")
        with self.assertRaises(ValueError):
            pipeline.addConfigPython("parameters", "fakePythonString")

    def test_parameter_types(self):
        """Test that a parameter that is overridden by a string has the type
        that it has in the pipeline, also in python blocks.
        """
        pipeline_str = textwrap.dedent(
            """
            description: Test Pipeline
            parameters:
               flag: true
               number: 5
               text: "5"
            tasks:
              add:
                class: test_pipeline.AddTask
                config:
                  python: |
                    config.addend = parameters.number if parameters.flag else -parameters.number
                    config.connections.in_tmpl = parameters.text
        """
        )
        pipeline = Pipeline.fromString(pipeline_str)
        pipeline.addConfigOverride("parameters", "flag", "False")
        pipeline.addConfigOverride("parameters", "number", "14")
        pipeline.addConfigOverride("parameters", "text", "14")
        config = pipeline.to_graph().tasks["add"].config
        self.assertEqual(config.addend, -14)
        self.assertEqual(config.connections.in_tmpl, "14")
        with self.assertRaisesRegex(ValueError, "must be true or false"):
            pipeline.addConfigOverride("parameters", "flag", "off course")

    def test_parameter_conversion(self) -> None:
        """Test the conversion of strings for each type of parameter."""
        pipeline = Pipeline.fromString(
            textwrap.dedent(
                """
                description: Test Pipeline
                parameters:
                  integer: 5
                  number: 1.5
                  items: [1, 2]
                  unset: null
                tasks:
                  add: test_pipeline.AddTask
                """
            )
        )
        for key, value, expected in (
            ("integer", "-7", -7),
            ("integer", "2.5", 2.5),
            ("number", "3", 3),
            ("number", "1e-5", 1e-5),
            ("number", "1e3", 1000.0),
            ("number", "null", None),
            # What is not a number stays a string.
            ("integer", "", ""),
            ("integer", "12:30:00", "12:30:00"),
            ("integer", "2025-01-01", "2025-01-01"),
            ("items", "[3, 4]", [3, 4]),
            # The type of this parameter is not known.
            ("unset", "False", "False"),
        ):
            with self.subTest(key=key, value=value):
                converted = pipeline._parse_parameter(key, value)
                self.assertEqual(converted, expected)
                self.assertIs(type(converted), type(expected))
        self.assertTrue(math.isnan(pipeline._parse_parameter("number", "nan")))
        with self.assertRaisesRegex(ValueError, "'items'.*not valid YAML"):
            pipeline.addConfigOverride("parameters", "items", "[3, 4")

    def testSerialization(self):
        pipeline = makeSimplePipeline(2)
        dump = str(pipeline)
        load = Pipeline.fromString(dump)
        self.assertEqual(pipeline, load)

    def testStepDefinition(self):
        """Test that step definitions propagate from Pipeline YAML definitions
        to PipelineGraph.
        """
        pipeline_str = textwrap.dedent(
            """
            description: Test Pipeline
            tasks:
              add: test_pipeline.AddTask
            subsets:
              step1: ["add"]
            steps:
              - label: "step1"
                dimensions: []
        """
        )
        # verify that parameters are used in expanding a pipeline
        pipeline = Pipeline.fromString(pipeline_str)
        pipeline_graph = pipeline.to_graph()
        self.assertEqual(list(pipeline_graph.steps), ["step1"])
        # Steps are kept when the pipeline is written.
        roundtripped = Pipeline.fromString(str(pipeline))
        self.assertEqual(roundtripped, pipeline)
        self.assertEqual(list(roundtripped.to_graph().steps), ["step1"])
        without_steps = Pipeline.fromString(pipeline_str.partition("steps:")[0])
        self.assertNotEqual(without_steps._pipelineIR, pipeline._pipelineIR)

        # A step without its subset could not be read again.
        pipeline.removeLabeledSubset("step1")
        self.assertEqual(Pipeline.fromString(str(pipeline)), pipeline)
        self.assertEqual(list(pipeline.to_graph().steps), [])

    def test_remove_task_in_subset(self) -> None:
        """Test that a pipeline can be written and read after a task that is in
        a labeled subset has been removed.
        """
        pipeline = makeSimplePipeline(2)
        pipeline.addLabeledSubset("both", "Both tasks.", {"task0", "task1"})
        pipeline.removeTask("task1")
        self.assertEqual(pipeline.subsets["both"], {"task0"})
        self.assertEqual(Pipeline.fromString(str(pipeline)), pipeline)

    def test_excluded_steps(self) -> None:
        """Test that a step that is modified on import to contain no tasks is
        initially preserved, but dropped later in further subsetting with
        mode=DROP (e.g. with URI parameters).
        """
        # This pipeline has two steps, but the second empty due to an import
        # exclusion of the only task in it.
        pg1 = Pipeline.from_uri("$TESTDIR/pipelines/step-exclusion.yaml").to_graph()
        self.assertEqual(list(pg1.steps), ["step1", "step2"])
        self.assertEqual(pg1.task_subsets["step1"], {"a", "b"})
        self.assertEqual(pg1.task_subsets["step2"], set())
        # If we load just one task from the pipeline (which subsets in DROP
        # mode), we want the already-empty step to be dropped as well, since
        # otherwise we'll get a complaint that there are steps and task 'a' is
        # not in any of them.
        pg2 = Pipeline.from_uri("$TESTDIR/pipelines/step-exclusion.yaml#a").to_graph()
        self.assertEqual(list(pg2.steps), [])


class MyMemoryTestCase(lsst.utils.tests.MemoryTestCase):
    """Run file leak tests."""


def setup_module(module):
    """Configure pytest."""
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
