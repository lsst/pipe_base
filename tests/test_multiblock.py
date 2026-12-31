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

from __future__ import annotations

import unittest
import uuid
from io import BytesIO

from lsst.pipe.base.quantum_graph._multiblock import (
    Address,
    AddressReader,
    AddressWriter,
    InvalidQuantumGraphFileError,
)


class AddressReaderTestCase(unittest.TestCase):
    """Tests for reading address files."""

    def setUp(self) -> None:
        # Include neighboring values, and values that use all bytes.
        ints = [1, 2, 3, 4, 255, 256, 257, 2**64 - 1, 2**64, 2**127, 2**128 - 2, 2**128 - 1]
        self.ids = [uuid.UUID(int=i) for i in ints]
        self.missing = [uuid.UUID(int=i) for i in (0, 5, 254, 2**64 + 1, 2**126, 2**128 - 3)]
        self.addresses = [
            {key: Address(100 * n, n + 1) for n, key in enumerate(self.ids)},
            {key: Address(7 * n, 3) for n, key in enumerate(self.ids) if n % 2},
        ]
        stream = BytesIO()
        AddressWriter(self.addresses).write(stream, int_size=8)
        self.data = stream.getvalue()

    def make_reader(self, rows_per_page: int, data: bytes | None = None) -> AddressReader:
        page_size = rows_per_page * AddressReader.compute_row_size(8, 2)
        return AddressReader.from_stream(
            BytesIO(self.data if data is None else data), page_size=page_size, n_addresses=2, int_size=8
        )

    def check_row(self, reader: AddressReader, n: int) -> None:
        row = reader.find(self.ids[n])
        self.assertEqual(row.key, self.ids[n])
        self.assertEqual(row.index, n)
        self.assertEqual(row.addresses, [a.get(self.ids[n], Address()) for a in self.addresses])

    def test_find(self) -> None:
        """Test finding single rows, with pages of different sizes."""
        for rows_per_page in range(1, len(self.ids) + 2):
            with self.subTest(rows_per_page=rows_per_page):
                shared_reader = self.make_reader(rows_per_page)
                for n in range(len(self.ids)):
                    reader = self.make_reader(rows_per_page)
                    self.check_row(reader, n)
                    # Only the row that was requested is interpreted.
                    self.assertEqual(reader.rows.keys(), {self.ids[n]})
                    self.check_row(shared_reader, n)
                for key in self.missing:
                    with self.assertRaises(LookupError):
                        shared_reader.find(key)

    def test_read_all(self) -> None:
        """Test reading all rows, with and without an earlier partial read."""
        for partial in ([], [0], [5, 11], range(len(self.ids))):
            with self.subTest(partial=partial):
                reader = self.make_reader(5)
                for n in partial:
                    self.check_row(reader, n)
                self.assertCountEqual(reader.read_all().keys(), self.ids)
                for n in range(len(self.ids)):
                    self.check_row(reader, n)
                for key in self.missing:
                    with self.assertRaises(LookupError):
                        reader.find(key)

    def test_empty(self) -> None:
        """Test a file without rows."""
        stream = BytesIO()
        AddressWriter([{}, {}]).write(stream, int_size=8)
        reader = self.make_reader(5, stream.getvalue())
        with self.assertRaises(LookupError):
            reader.find(self.ids[0])
        self.assertEqual(reader.read_all(), {})

    def test_truncated(self) -> None:
        """Test a file whose last row is incomplete."""
        reader = self.make_reader(5, self.data[:-1])
        with self.assertRaises(InvalidQuantumGraphFileError):
            reader.find(self.ids[-1])


if __name__ == "__main__":
    unittest.main()
