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

from __future__ import annotations

__all__ = ["CachingLimitedButler"]

import logging
import operator
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Set
from typing import Any

from lsst.daf.butler import (
    ButlerMetrics,
    DatasetId,
    DatasetProvenance,
    DatasetRef,
    DeferredDatasetHandle,
    DimensionUniverse,
    LimitedButler,
    StorageClass,
)

from ._dataset_handle import InMemoryDatasetHandle

_LOG = logging.getLogger(__name__)


class CachingLimitedButler(LimitedButler):
    """A `LimitedButler` that caches datasets.

    A `CachingLimitedButler` caches on both `.put()` and `.get()`. For each
    dataset type it holds the most recently used dataset, or with
    ``cache_sizes`` several, e.g. a calibration for each of a number of
    detectors and filters. A cached dataset is only returned for a reference
    with the same dataset ID, and is assumed not to change while it is cached,
    as nothing but `pruneDatasets` on this butler invalidates it.

    The dataset types which will be cached on put/get are controlled via the
    `cache_on_put` and `cache_on_get` attributes, respectively.

    By default, copies of the cached items are returned on `get`, so that code
    is free to operate on data in-place. Nothing is copied on `put`, though,
    so an object must not be modified once it has been put, or the cached
    dataset changes with it. A `no_copy_on_cache` attribute also
    exists to tell the `CachingLimitedButler` not to return copies when it is
    known that the calling code can be trusted not to change values, e.g. when
    passing calibs to `isrTask`.

    Parameters
    ----------
    wrapped : `LimitedButler`
        The butler to wrap.
    cache_on_put : `set` [`str`], optional
        The dataset types to cache on put.
    cache_on_get : `set` [`str`], optional
        The dataset types to cache on get.
    no_copy_on_cache : `set` [`str`], optional
        The dataset types for which to not return copies when cached.
    cache_sizes : `~collections.abc.Mapping` [`str`, `int`], optional
        The number of datasets of each dataset type to hold, keyed by dataset
        type name, evicting the least recently used. Dataset types not in the
        mapping hold one.

    Raises
    ------
    TypeError
        Raised if a size in ``cache_sizes`` is not an integer.
    ValueError
        Raised if ``cache_sizes`` names a dataset type that is not cached on
        put or get, or gives a size of less than one.
    """

    def __init__(
        self,
        wrapped: LimitedButler,
        cache_on_put: Set[str] = frozenset(),
        cache_on_get: Set[str] = frozenset(),
        no_copy_on_cache: Set[str] = frozenset(),
        cache_sizes: Mapping[str, int] | None = None,
    ):
        self._wrapped = wrapped
        self.storageClasses = self._wrapped.storageClasses
        self._cache_on_put = cache_on_put
        self._cache_on_get = cache_on_get
        # OrderedDict rather than dict for its move_to_end and
        # popitem(last=False), which keep each dataset type's entries in
        # least to most recently used order for eviction.
        self._cache: dict[str, OrderedDict[DatasetId, InMemoryDatasetHandle]] = {}
        self._no_copy_on_cache = no_copy_on_cache
        self._cache_sizes: dict[str, int] = {}
        for name, size in (cache_sizes or {}).items():
            if name not in cache_on_put and name not in cache_on_get:
                raise ValueError(f"Cache size given for {name!r}, which is not cached on put or get.")
            try:
                size = operator.index(size)
            except TypeError:
                raise TypeError(f"Cache size for {name!r} must be an integer, not {size!r}.") from None
            if size < 1:
                raise ValueError(f"Cache size for {name!r} must be at least 1, not {size}.")
            self._cache_sizes[name] = size

    def close(self) -> None:
        self._wrapped.close()

    @property
    def _metrics(self) -> ButlerMetrics:
        # Need to always forward from the wrapped metrics object.
        return self._wrapped._metrics

    @_metrics.setter
    def _metrics(self, metrics: ButlerMetrics) -> None:
        # Allow record_metrics() context manager to override the wrapped
        # butler.
        self._wrapped._metrics = metrics

    def _get_cached(self, ref: DatasetRef) -> InMemoryDatasetHandle | None:
        entries = self._cache.get(ref.datasetType.name)
        if entries is None or (handle := entries.get(ref.id)) is None:
            return None
        entries.move_to_end(ref.id)
        return handle

    def _add_to_cache(self, ref: DatasetRef, handle: InMemoryDatasetHandle) -> None:
        entries = self._cache.setdefault(ref.datasetType.name, OrderedDict())
        entries[ref.id] = handle
        entries.move_to_end(ref.id)
        while len(entries) > self._cache_sizes.get(ref.datasetType.name, 1):
            entries.popitem(last=False)

    def get(
        self,
        ref: DatasetRef,
        /,
        *,
        parameters: dict[str, Any] | None = None,
        storageClass: StorageClass | str | None = None,
    ) -> Any:
        if storageClass is None:
            storageClass = ref.datasetType.storageClass
        elif isinstance(storageClass, str):
            storageClass = self.storageClasses.getStorageClass(storageClass)

        handle = self._get_cached(ref)
        if (
            handle is not None
            and ref.datasetType.name in self._cache_on_get
            and handle.storageClass != storageClass
        ):
            # The cached object was converted for another reader, and may have
            # lost information that this reader needs.
            handle = None
        if handle is not None:
            _LOG.debug("Returning cached dataset %s", ref)
            return handle.get(parameters=parameters, storageClass=storageClass)

        obj = self._wrapped.get(ref, parameters=parameters, storageClass=storageClass)
        if ref.datasetType.name in self._cache_on_get and not parameters:
            handle = InMemoryDatasetHandle(
                obj,
                storageClass=storageClass,
                dataId=ref.dataId,
                copy=ref.datasetType.name not in self._no_copy_on_cache,
            )
            # and not parameters is to make sure we don't cache sub-images etc
            self._add_to_cache(ref, handle)
            _LOG.debug("Cached dataset %s", ref)
            # make sure copy fires if needed
            return handle.get()
        return obj

    def getDeferred(
        self,
        ref: DatasetRef,
        /,
        *,
        parameters: dict[str, Any] | None = None,
        storageClass: str | StorageClass | None = None,
    ) -> DeferredDatasetHandle:
        # note that this does not use the cache at all
        return self._wrapped.getDeferred(ref, parameters=parameters, storageClass=storageClass)

    def stored_many(self, refs: Iterable[DatasetRef]) -> dict[DatasetRef, bool]:
        result = {}
        unknown_refs = []
        for ref in refs:
            if ref.id in self._cache.get(ref.datasetType.name, {}):
                result[ref] = True
                continue
            unknown_refs.append(ref)

        result.update(self._wrapped.stored_many(unknown_refs))
        return result

    def isWriteable(self) -> bool:
        return self._wrapped.isWriteable()

    def put(self, obj: Any, ref: DatasetRef, /, *, provenance: DatasetProvenance | None = None) -> DatasetRef:
        stored_ref = self._wrapped.put(obj, ref, provenance=provenance)
        if ref.datasetType.name in self._cache_on_put:
            self._add_to_cache(
                ref,
                InMemoryDatasetHandle(
                    obj,
                    storageClass=ref.datasetType.storageClass,
                    dataId=ref.dataId,
                    copy=ref.datasetType.name not in self._no_copy_on_cache,
                ),
            )
            _LOG.debug("Cached dataset %s on put", ref)
        return stored_ref

    def pruneDatasets(
        self,
        refs: Iterable[DatasetRef],
        *,
        disassociate: bool = True,
        unstore: bool = False,
        tags: Iterable[str] = (),
        purge: bool = False,
    ) -> None:
        refs = list(refs)
        for ref in refs:
            if (entries := self._cache.get(ref.datasetType.name)) is not None:
                entries.pop(ref.id, None)

        return self._wrapped.pruneDatasets(
            refs, disassociate=disassociate, unstore=unstore, tags=tags, purge=purge
        )

    @property
    def dimensions(self) -> DimensionUniverse:
        return self._wrapped.dimensions

    @property
    def _datastore(self) -> Any:
        return self._wrapped._datastore

    @_datastore.setter  # demanded by MyPy since we declare it to be an instance attribute in LimitedButler.
    def _datastore(self, value: Any) -> None:
        self._wrapped._datastore = value
