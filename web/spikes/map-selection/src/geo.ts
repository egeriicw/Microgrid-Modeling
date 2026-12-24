import Flatbush from "flatbush";
import type { Feature, MultiPolygon, Polygon, Position } from "geojson";

export type Footprint = Feature<Polygon | MultiPolygon, Record<string, unknown>>;
export type Rect = [minX: number, minY: number, maxX: number, maxY: number];

const polygonsOf = (f: Footprint): Position[][][] =>
  f.geometry.type === "Polygon" ? [f.geometry.coordinates] : f.geometry.coordinates;

export function boundsOf(f: Footprint): Rect {
  const r: Rect = [Infinity, Infinity, -Infinity, -Infinity];
  for (const poly of polygonsOf(f))
    for (const [x, y] of poly[0] ?? []) {
      if (x < r[0]) r[0] = x;
      if (y < r[1]) r[1] = y;
      if (x > r[2]) r[2] = x;
      if (y > r[3]) r[3] = y;
    }
  return r;
}

function ringArea(ring: Position[]): number {
  // Local flat projection using the ellipsoid's radii at this latitude: accurate for building-sized shapes.
  const lat = (ring[0][1] * Math.PI) / 180;
  const e2 = 0.00669437999014;
  const w = 1 - e2 * Math.sin(lat) ** 2;
  const deg = Math.PI / 180;
  const mx = ((6378137 * Math.cos(lat)) / Math.sqrt(w)) * deg;
  const my = ((6378137 * (1 - e2)) / w ** 1.5) * deg;
  const [ox, oy] = ring[0];
  let sum = 0;
  for (let i = 1; i < ring.length; i++)
    sum += (ring[i - 1][0] - ox) * (ring[i][1] - oy) - (ring[i][0] - ox) * (ring[i - 1][1] - oy);
  return Math.abs(sum / 2) * mx * my;
}

/** Footprint area in square metres, holes subtracted. */
export function areaM2(f: Footprint): number {
  let total = 0;
  for (const poly of polygonsOf(f)) poly.forEach((ring, i) => (total += (i ? -1 : 1) * ringArea(ring)));
  return total;
}

function inPolygon(poly: Position[][], x: number, y: number): boolean {
  let inside = false; // even-odd over all rings, so holes count as outside
  for (const ring of poly)
    for (let i = 1; i < ring.length; i++) {
      const [ax, ay] = ring[i - 1];
      const [bx, by] = ring[i];
      if (ay > y !== by > y && x < ((bx - ax) * (y - ay)) / (by - ay) + ax) inside = !inside;
    }
  return inside;
}

function segmentHitsRect([ax, ay]: Position, [bx, by]: Position, r: Rect): boolean {
  let t0 = 0;
  let t1 = 1;
  const dx = bx - ax;
  const dy = by - ay;
  for (const [p, q] of [[-dx, ax - r[0]], [dx, r[2] - ax], [-dy, ay - r[1]], [dy, r[3] - ay]]) {
    if (p === 0) {
      if (q < 0) return false;
    } else if (p < 0) t0 = Math.max(t0, q / p);
    else t1 = Math.min(t1, q / p);
  }
  return t0 <= t1;
}

function hitsRect(f: Footprint, r: Rect): boolean {
  return polygonsOf(f).some(
    (poly) =>
      poly.some((ring) => ring.some((p, i) => i > 0 && segmentHitsRect(ring[i - 1], p, r))) ||
      inPolygon(poly, r[0], r[1]), // the box lies wholly inside the footprint
  );
}

/** Selection works on the source geometry, not on what the map happens to have drawn. */
export class FootprintIndex {
  readonly bounds: Rect;
  private tree: Flatbush;
  private boxes: Float64Array;

  constructor(private features: Footprint[]) {
    this.tree = new Flatbush(features.length);
    this.boxes = new Float64Array(features.length * 4);
    features.forEach((f, i) => {
      const b = boundsOf(f);
      this.boxes.set(b, i * 4);
      this.tree.add(...b);
    });
    this.tree.finish();
    this.bounds = [this.tree.minX, this.tree.minY, this.tree.maxX, this.tree.maxY];
  }

  inRect(r: Rect): number[] {
    const b = this.boxes;
    return this.tree.search(...r).filter((i) => {
      const k = i * 4;
      const contained = b[k] >= r[0] && b[k + 1] >= r[1] && b[k + 2] <= r[2] && b[k + 3] <= r[3];
      return contained || hitsRect(this.features[i], r);
    });
  }

  /** The building under a point. Where footprints overlap, the last in the file (drawn on top) wins. */
  at(x: number, y: number): number | undefined {
    const hits = this.tree.search(x, y, x, y).filter((i) => polygonsOf(this.features[i]).some((p) => inPolygon(p, x, y)));
    return hits.length ? Math.max(...hits) : undefined;
  }
}
