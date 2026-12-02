import os
import struct
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))
from pipeline.terrain_mesh import INTERVALS, _write_tile
from pipeline.terrain_validation import inspect_quantized_mesh


def decode_tile(path):
    data = path.read_bytes()
    low, high = struct.unpack_from("<ff", data, 24)
    count = struct.unpack_from("<I", data, 88)[0]
    deltas = np.frombuffer(data, dtype="<u2", count=count * 3, offset=92).astype(int)
    vertices = np.cumsum(((deltas >> 1) ^ -(deltas & 1)).reshape(3, count), axis=1)
    u, v, h = vertices
    heights = low + h * (high - low) / 32767

    offset = 92 + count * 6
    faces = struct.unpack_from("<I", data, offset)[0]
    codes = np.frombuffer(data, dtype="<u2", offset=offset + 4, count=faces * 3)
    highest = 0
    indices = []
    for code in codes.tolist():
        indices.append(highest - code)
        if code == 0:
            highest += 1
    return u, v, heights, np.array(indices).reshape(-1, 3)


class TerrainMeshTest(unittest.TestCase):
    def test_adjacent_tiles_preserve_source_heights_winding_and_shared_edges(self):
        zoom = 18
        span = 180 / (1 << zoom)
        x, y = 279700, 202500
        west, south = x * span - 180, y * span - 90
        step = span / INTERVALS
        # Raster pixel centres coincide with the two tiles' sample vertices.
        width, height = 2 * INTERVALS + 1, INTERVALS + 1
        transform = (west - step / 2, step, 0, south + span + step / 2, 0, -step)
        rows, cols = np.indices((height, width))
        raster = (331 + 0.2 * cols + np.sin(rows / 3) * 4).astype("float32")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            edges = []
            for index in (0, 1):
                _write_tile(directory, raster, transform, zoom, x + index, y)
                path = directory / str(zoom) / str(x + index) / f"{y}.terrain"
                details = inspect_quantized_mesh(path)
                self.assertEqual(details["extension_ids"], [1])
                self.assertEqual(set(details["edge_vertex_counts"].values()), {height})
                u, v, elevations, faces = decode_tile(path)
                self.assertGreaterEqual(faces.min(), 0)
                self.assertLess(faces.max(), len(u))
                a, b, c = faces.T
                areas = (u[b] - u[a]) * (v[c] - v[a]) - (v[b] - v[a]) * (u[c] - u[a])
                self.assertTrue((areas > 0).all())
                self.assertEqual(areas.sum(), 2 * 32767 ** 2)
                source_col = np.rint(u * INTERVALS / 32767).astype(int) + index * INTERVALS
                source_row = INTERVALS - np.rint(v * INTERVALS / 32767).astype(int)
                np.testing.assert_allclose(elevations, raster[source_row, source_col], atol=0.002)
                edge = np.flatnonzero(u == (32767 if index == 0 else 0))
                edges.append(elevations[edge[np.argsort(v[edge])]])
                horizon = struct.unpack_from("<3d", path.read_bytes(), 64)
                self.assertAlmostEqual(np.linalg.norm(horizon), 1, places=2)
            np.testing.assert_allclose(*edges, atol=0.002)

    def test_uncovered_roots_are_finite_and_at_zero_height(self):
        with tempfile.TemporaryDirectory() as tmp:
            raster = np.full((2, 2), -9999, dtype="float32")
            for x in (0, 1):
                _write_tile(Path(tmp), raster, (12, 0.01, 0, 49, 0, -0.01), 0, x, 0)
                tile = Path(tmp) / "0" / str(x) / "0.terrain"
                self.assertEqual(inspect_quantized_mesh(tile)["extension_ids"], [1])
                self.assertEqual(struct.unpack_from("<ff", tile.read_bytes(), 24), (0, 0))
