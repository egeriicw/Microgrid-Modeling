// Synthetic footprints: a jittered grid of rotated rectangles. Usage: node scripts/generate.mjs <outDir> [count ...]
import { createWriteStream, mkdirSync } from "node:fs";
import { once } from "node:events";
import { join } from "node:path";

const [outDir, ...counts] = process.argv.slice(2);
if (!outDir) throw new Error("Usage: node scripts/generate.mjs <outDir> [count ...]");
mkdirSync(outDir, { recursive: true });

function random(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const LAT0 = 40, LON0 = -100, SPACING = 32; // metres between grid points; an arbitrary place
const my = 111_000, mx = my * Math.cos((LAT0 * Math.PI) / 180);
const USES = ["single_family", "single_family", "single_family", "multifamily", "office", "retail"];

for (const n of counts.length ? counts.map(Number) : [1000, 20000, 160000, 500000]) {
  const rnd = random(n);
  const side = Math.ceil(Math.sqrt(n));
  const out = createWriteStream(join(outDir, `synthetic_${n}.geojson`));
  out.write('{"type":"FeatureCollection","features":[');
  for (let i = 0; i < n; i++) {
    const cx = ((i % side) + rnd() * 0.3) * SPACING;
    const cy = (Math.floor(i / side) + rnd() * 0.3) * SPACING;
    const w = 7 + rnd() * 12, d = 7 + rnd() * 12, a = rnd() * 0.4;
    const ring = [[-1, -1], [1, -1], [1, 1], [-1, 1], [-1, -1]].map(([sx, sy]) => {
      const x = (sx * w) / 2, y = (sy * d) / 2;
      return [
        +(LON0 + (cx + x * Math.cos(a) - y * Math.sin(a)) / mx).toFixed(7),
        +(LAT0 + (cy + x * Math.sin(a) + y * Math.cos(a)) / my).toFixed(7),
      ];
    });
    const stories = 1 + Math.floor(rnd() * 4);
    const properties = {
      building_id: `S${i}`, use: USES[Math.floor(rnd() * USES.length)], stories,
      floor_area_m2: Math.round(w * d * stories), year_built: 1880 + Math.floor(rnd() * 145),
    };
    const line = JSON.stringify({ type: "Feature", properties, geometry: { type: "Polygon", coordinates: [ring] } });
    if (!out.write((i ? ",\n" : "\n") + line)) await once(out, "drain");
  }
  out.end("\n]}");
  await once(out, "finish");
  console.log(out.path);
}
