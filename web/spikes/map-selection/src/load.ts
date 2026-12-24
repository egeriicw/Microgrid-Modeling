import type { FeatureCollection } from "geojson";
import shp from "shpjs";
import { FootprintIndex, boundsOf, type Footprint } from "./geo";

export interface Loaded {
  name: string;
  features: Footprint[];
  index: FootprintIndex;
  skipped: number;
  /** Milliseconds: file to GeoJSON objects, then building the selection index. */
  timing: { parse: number; index: number };
}

async function toCollections(file: File): Promise<FeatureCollection[]> {
  if (/\.zip$/i.test(file.name)) {
    const out = await shp(await file.arrayBuffer());
    return Array.isArray(out) ? out : [out];
  }
  const text = await file.text();
  // Chrome returns "" rather than failing when a file is longer than its maximum string (about 512 MB).
  if (!text && file.size) throw new Error("This file is too large for the browser to read as text.");
  return [JSON.parse(text) as FeatureCollection];
}

export async function loadFootprints(file: File): Promise<Loaded> {
  const t0 = performance.now();
  const layers = await toCollections(file);
  if (layers.length !== 1)
    throw new Error(`The zip holds ${layers.length} layers; supply one layer per file.`);
  const all = layers[0].features;
  if (!Array.isArray(all)) throw new Error("Not a GeoJSON FeatureCollection.");
  const t1 = performance.now();
  const features = all.filter(
    (f): f is Footprint =>
      (f.geometry?.type === "Polygon" || f.geometry?.type === "MultiPolygon") && Number.isFinite(boundsOf(f as Footprint)[0]),
  );
  if (!features.length) throw new Error("No polygon features in this file.");
  const index = new FootprintIndex(features);
  const [x0, y0, x1, y1] = index.bounds;
  if (x0 < -180 || x1 > 180 || y0 < -90 || y1 > 90)
    throw new Error("Coordinates are not longitude/latitude. For a shapefile, include the .prj file in the zip.");
  return {
    name: file.name,
    features,
    index,
    skipped: all.length - features.length,
    timing: { parse: t1 - t0, index: performance.now() - t1 },
  };
}
