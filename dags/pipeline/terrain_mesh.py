"""Generate geographic TMS quantized-mesh tiles from the prepared DGM1 elevation grid."""

import json
import math
import struct
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import numpy as np
from pydelatin import Delatin
from quantized_mesh_encoder import WGS84, VertexNormalsExtension, encode


# At zoom 18 this samples roughly every 0.8 m east-west and 1.2 m north-south
# in Regensburg. Shared tile edges use the exact same sample coordinates.
INTERVALS = 64
MAX_ZOOM = 18


def _sample_heights(raster, transform, west, south, span):
    offsets = np.linspace(0, span, INTERVALS + 1)
    cols = np.floor((west + offsets - transform[0]) / transform[1]).astype(int)
    rows = np.floor((south + offsets - transform[3]) / transform[5]).astype(int)
    height, width = raster.shape
    samples = raster[np.ix_(rows.clip(0, height - 1), cols.clip(0, width - 1))]
    valid = ((rows >= 0) & (rows < height))[:, None] & ((cols >= 0) & (cols < width))
    # Fill uncovered parts of regional tiles at zero metres, including the
    # empty western root tile that Cesium requests when opening the layer.
    return np.where(valid & (samples != -9999), samples, 0)


def _mesh_triangles(heights, zoom):
    """Return counterclockwise triangle indices into the south-to-north grid."""
    width = INTERVALS + 1
    if zoom < 8:
        # Even flat terrain needs interior vertices to follow Earth's curvature.
        grid = np.arange(width * width).reshape(width, width)
        sw, se = grid[:-1, :-1], grid[:-1, 1:]
        nw, ne = grid[1:, :-1], grid[1:, 1:]
        return np.stack((sw, se, ne, sw, ne, nw), axis=-1).reshape(-1, 3)

    # Delatin expects north-to-south rows and returns coordinates with y north.
    mesh = Delatin(heights[::-1], max_error=0.25)
    xy = mesh.vertices[:, :2].astype(int)
    sample_ids = xy[:, 1] * width + xy[:, 0]
    triangles = mesh.triangles
    faces = sample_ids[triangles]

    # Two independent simplifications can omit different edge vertices. Split
    # just the faces on the perimeter until every shared sample is present.
    coords = xy[triangles]
    boundary = np.zeros(len(faces), dtype=bool)
    for axis in (0, 1):
        for limit in (0, INTERVALS):
            boundary |= np.count_nonzero(coords[:, :, axis] == limit, axis=1) >= 2
    perimeter = _split_boundary_faces(faces[boundary], width)
    return np.concatenate((faces[~boundary], perimeter))


def _split_boundary_faces(faces, width):
    pending = faces.tolist()
    perimeter = []
    while pending:
        triangle = pending.pop()
        for i, a in enumerate(triangle):
            b, c = triangle[(i + 1) % 3], triangle[(i + 2) % 3]
            ay, ax = divmod(a, width)
            by, bx = divmod(b, width)
            if ax == bx and ax in (0, INTERVALS) and abs(ay - by) > 1:
                mid = ((ay + by) // 2) * width + ax
            elif ay == by and ay in (0, INTERVALS) and abs(ax - bx) > 1:
                mid = ay * width + (ax + bx) // 2
            else:
                continue
            pending.extend(([a, mid, c], [mid, b, c]))
            break
        else:
            perimeter.append(triangle)
    return perimeter


def _write_tile(directory, raster, transform, zoom, x, y):
    span = 180 / (1 << zoom)
    west, south = x * span - 180, y * span - 90
    heights = _sample_heights(raster, transform, west, south, span)
    faces = _mesh_triangles(heights, zoom)

    # High-water-mark encoding requires vertices in first-use order.
    used, first_use = np.unique(faces, return_index=True)
    sample_ids = used[np.argsort(first_use)]
    index_by_sample = np.empty(heights.size, dtype=np.uint32)
    index_by_sample[sample_ids] = np.arange(len(sample_ids))
    indices = index_by_sample[faces]
    rows, cols = np.divmod(sample_ids, INTERVALS + 1)
    positions = np.column_stack((
        west + cols * (span / INTERVALS),
        south + rows * (span / INTERVALS),
        heights[rows, cols],
    ))
    normals = VertexNormalsExtension(positions=positions, indices=indices)
    path = directory / str(zoom) / str(x) / f"{y}.terrain"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w+b") as stream:
        # Encoder 0.5.0 returns the horizon point in metres. Cesium requires
        # ellipsoid-scaled coordinates. A hemispheric root has its limiting
        # horizon point at infinity along its central meridian.
        with np.errstate(divide="ignore", invalid="ignore"):
            encode(stream, positions, indices, bounds=(west, south, west + span, south + span),
                   sphere_method="bounding_box", extensions=(normals,))
        if zoom == 0:
            horizon = (0, -1e15 if x == 0 else 1e15, 0)
        else:
            stream.seek(64)
            ecef = struct.unpack("<3d", stream.read(24))
            horizon = np.divide(ecef, (WGS84.a, WGS84.a, WGS84.b))
        stream.seek(64)
        stream.write(struct.pack("<3d", *horizon))
    temporary.replace(path)


def _write_column(x, directory, raster, transform, zoom, y0, y1):
    for y in range(y0, y1 + 1):
        _write_tile(directory, raster, transform, zoom, x, y)


def generate_tiles(job_dir: Path, workers: int) -> list[list[dict[str, int]]]:
    """Write the terrain pyramid and return its layer.json availability ranges."""
    metadata = job_dir / "dgm1_metadata"
    info = json.loads((metadata / "elevations.gdalinfo.json").read_text())
    width, height = info["size"]
    raster = np.memmap(job_dir / "dgm1_vrt" / "elevations.bin", mode="r",
                       dtype="<f4", shape=(height, width))
    transform = info["geoTransform"]
    west, south, east, north = json.loads(
        (metadata / "source_validation.json").read_text()
    )["bounds_wgs84"]
    directory = job_dir / "terrain"
    available = []

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for zoom in range(MAX_ZOOM + 1):
            span = 180 / (1 << zoom)
            x0, x1 = math.floor((west + 180) / span), math.ceil((east + 180) / span) - 1
            y0, y1 = math.floor((south + 90) / span), math.ceil((north + 90) / span) - 1
            if zoom == 0:
                x0, x1 = 0, 1
            # One column per work item keeps queued jobs bounded at high zoom.
            write_column = partial(_write_column, directory=directory, raster=raster,
                                   transform=transform, zoom=zoom, y0=y0, y1=y1)
            list(pool.map(write_column, range(x0, x1 + 1)))
            available.append([{"startX": x0, "startY": y0, "endX": x1, "endY": y1}])
    return available
