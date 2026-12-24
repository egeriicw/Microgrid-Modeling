// shpjs 6 ships no types and @types/shpjs only covers version 3, so declare the one function used.
declare module "shpjs" {
  import type { FeatureCollection } from "geojson";
  type Layer = FeatureCollection & { fileName?: string };
  export default function shp(zip: ArrayBuffer): Promise<Layer | Layer[]>;
}
