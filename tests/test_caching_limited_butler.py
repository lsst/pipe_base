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

"""Tests for execution butler."""

import os
import unittest

import lsst.utils.tests
from lsst.daf.butler import DatasetRef, DatasetType, MissingDatasetTypeError
from lsst.pipe.base.caching_limited_butler import CachingLimitedButler
from lsst.pipe.base.tests.in_memory_limited_butler import InMemoryLimitedButler
from lsst.pipe.base.tests.mocks import DynamicConnectionConfig, InMemoryRepo, MockDataset, get_mock_name

TESTDIR = os.path.abspath(os.path.dirname(__file__))


def _mock_dataset(ref: DatasetRef) -> MockDataset:
    return MockDataset(
        dataset_id=ref.id,
        dataset_type=ref.datasetType.to_simple(),
        data_id=dict(ref.dataId.mapping),
        run=ref.run,
    )


class CachingLimitedButlerTestCase(unittest.TestCase):
    """Tests for CachingLimitedButler."""

    # TODO: expand these tests in DM-43353

    def test_init(self):
        helper = InMemoryRepo("base.yaml")
        self.enterContext(helper)
        helper.add_task()
        refs = helper.insert_datasets("dataset_auto0")
        in_memory_butler = helper.make_limited_butler()
        caching_butler = CachingLimitedButler(in_memory_butler)
        mock_dataset = caching_butler.get(refs[0])
        self.assertIsNotNone(mock_dataset)
        with caching_butler.record_metrics() as metrics:
            caching_butler.get(refs[0])
            self.assertEqual(metrics.n_get, 1)

    def test_storage_class_conversion(self):
        """A dataset that was converted for one reader is not converted again
        for the next one.
        """
        helper = InMemoryRepo("base.yaml")
        self.enterContext(helper)
        helper.add_task(
            inputs={"i": DynamicConnectionConfig(dataset_type_name="table", storage_class="ArrowAstropy")}
        )
        (ref,) = helper.insert_datasets("table")
        caching_butler = CachingLimitedButler(helper.make_limited_butler(), cache_on_get={"table"})
        data_frame = caching_butler.get(ref, storageClass=get_mock_name("DataFrame"))
        self.assertEqual(data_frame.storage_class, get_mock_name("DataFrame"))
        self.assertIsNotNone(data_frame.converted_from)
        with caching_butler.record_metrics() as metrics:
            for _ in range(2):
                self.assertIsNone(caching_butler.get(ref).converted_from)
            self.assertEqual(metrics.n_get, 1)

    def _make_flat_like_datasets(self) -> tuple[list[DatasetRef], InMemoryLimitedButler]:
        """Make a dataset for every detector and physical filter, as for
        flats, and a limited butler holding them all.
        """
        helper = InMemoryRepo("base.yaml")
        self.enterContext(helper)
        helper.add_task(dimensions=["detector", "physical_filter"])
        refs = helper.insert_datasets("dataset_auto0")
        return refs, helper.make_limited_butler()

    def test_holds_one_dataset_by_default(self):
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        caching_butler = CachingLimitedButler(butler, cache_on_get={name})
        caching_butler.get(refs[0])
        caching_butler.get(refs[1])
        with caching_butler.record_metrics() as metrics:
            caching_butler.get(refs[1])
            self.assertEqual(metrics.n_get, 0)
            caching_butler.get(refs[0])
            self.assertEqual(metrics.n_get, 1)

    def test_cache_sizes_serve_each_detector_and_filter_its_own_dataset(self):
        refs, butler = self._make_flat_like_datasets()
        self.assertGreater(len({ref.dataId["detector"] for ref in refs}), 1)
        self.assertGreater(len({ref.dataId["physical_filter"] for ref in refs}), 1)
        name = refs[0].datasetType.name
        caching_butler = CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: len(refs)})
        for ref in refs:
            caching_butler.get(ref)
        with caching_butler.record_metrics() as metrics:
            for ref in refs:
                dataset = caching_butler.get(ref)
                self.assertEqual(dataset.dataset_id, ref.id)
                self.assertEqual(dataset.data_id, dict(ref.dataId.mapping))
            self.assertEqual(metrics.n_get, 0)

    def test_cache_sizes_are_per_dataset_type(self):
        helper = InMemoryRepo("base.yaml")
        self.enterContext(helper)
        helper.add_task(dimensions=["detector", "physical_filter"])
        helper.add_task(dimensions=["detector", "physical_filter"])
        sized = helper.insert_datasets("dataset_auto0")
        unsized = helper.insert_datasets("dataset_auto1")
        sized_name = sized[0].datasetType.name
        unsized_name = unsized[0].datasetType.name
        caching_butler = CachingLimitedButler(
            helper.make_limited_butler(),
            cache_on_get={sized_name, unsized_name},
            cache_sizes={sized_name: 2},
        )
        for ref in (sized[0], sized[1], unsized[0], unsized[1]):
            caching_butler.get(ref)
        with caching_butler.record_metrics() as metrics:
            for ref in (sized[0], sized[1], unsized[1]):
                caching_butler.get(ref)
            self.assertEqual(metrics.n_get, 0)
            caching_butler.get(unsized[0])
            self.assertEqual(metrics.n_get, 1)

    def test_cache_sizes_must_be_at_least_one(self):
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        for size in (0, -1):
            with self.subTest(size=size), self.assertRaises(ValueError):
                CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: size})

    def test_cache_sizes_must_be_integers(self):
        # A float size, nan above all, compares in ways that would let the
        # cache grow without limit.
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        for size in (1.5, float("nan"), "4"):
            with self.subTest(size=size), self.assertRaises(TypeError):
                CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: size})

    def test_cache_sizes_must_name_a_cached_dataset_type(self):
        # A misspelled name would otherwise be ignored, leaving the intended
        # dataset type holding only one.
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        with self.assertRaises(ValueError):
            CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={f"{name}s": 2})

    def test_evicts_least_recently_used(self):
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        a, b, c = refs[:3]
        caching_butler = CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: 2})
        for ref in (a, b, a, c):
            caching_butler.get(ref)
        with caching_butler.record_metrics() as metrics:
            caching_butler.get(a)
            caching_butler.get(c)
            self.assertEqual(metrics.n_get, 0)
            caching_butler.get(b)
            self.assertEqual(metrics.n_get, 1)

    def test_new_dataset_with_same_data_id_is_not_served_from_cache(self):
        # As for a flat recertified for the same detector and filter.
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        old_ref = refs[0]
        new_ref = DatasetRef(old_ref.datasetType, old_ref.dataId, run="recertified")
        butler.put(_mock_dataset(new_ref), new_ref)
        caching_butler = CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: len(refs)})
        caching_butler.get(old_ref)
        with caching_butler.record_metrics() as metrics:
            dataset = caching_butler.get(new_ref)
            self.assertEqual(metrics.n_get, 1)
        self.assertEqual(dataset.dataset_id, new_ref.id)

    def test_cache_sizes_apply_on_put(self):
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        new_refs = [DatasetRef(ref.datasetType, ref.dataId, run="output") for ref in refs[:3]]
        caching_butler = CachingLimitedButler(butler, cache_on_put={name}, cache_sizes={name: 2})
        for ref in new_refs:
            caching_butler.put(_mock_dataset(ref), ref)
        with caching_butler.record_metrics() as metrics:
            for ref in new_refs[1:]:
                self.assertEqual(caching_butler.get(ref).dataset_id, ref.id)
            self.assertEqual(metrics.n_get, 0)
            caching_butler.get(new_refs[0])
            self.assertEqual(metrics.n_get, 1)

    def test_failed_put_is_not_cached(self):
        # The wrapped butler rejects a dataset type it does not know, so the
        # dataset is never stored and must not be reported or served as if
        # it were.
        refs, butler = self._make_flat_like_datasets()
        dataset_type = DatasetType(
            "unregistered", refs[0].datasetType.dimensions, refs[0].datasetType.storageClass
        )
        ref = DatasetRef(dataset_type, refs[0].dataId, run="output")
        caching_butler = CachingLimitedButler(butler, cache_on_put={dataset_type.name})
        with self.assertRaises(MissingDatasetTypeError):
            caching_butler.put(_mock_dataset(ref), ref)
        self.assertEqual(caching_butler.stored_many([ref]), {ref: False})
        with self.assertRaises(FileNotFoundError):
            caching_butler.get(ref)

    def test_pruned_dataset_is_not_served_from_cache(self):
        refs, butler = self._make_flat_like_datasets()
        name = refs[0].datasetType.name
        kept, pruned = refs[:2]
        caching_butler = CachingLimitedButler(butler, cache_on_get={name}, cache_sizes={name: 2})
        caching_butler.get(kept)
        caching_butler.get(pruned)
        caching_butler.pruneDatasets([pruned], unstore=True, purge=True)
        self.assertEqual(caching_butler.stored_many([kept, pruned]), {kept: True, pruned: False})
        with self.assertRaises(FileNotFoundError):
            caching_butler.get(pruned)
        with caching_butler.record_metrics() as metrics:
            caching_butler.get(kept)
            self.assertEqual(metrics.n_get, 0)


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
