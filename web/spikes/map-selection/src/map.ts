import * as maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import type { Rect } from "./geo";
import type { Loaded } from "./load";

maplibregl.setWorkerUrl(workerUrl);

const SOURCE = "footprints";
// Shape simplification. The library default (0.375) also drops buildings too small to see when zoomed out;
// open the page with ?tolerance=0 to keep them all.
const TOLERANCE = Number(new URLSearchParams(location.search).get("tolerance") ?? 0.375);

export interface Handlers {
  onClick(lng: number, lat: number, startedAt: number): void;
  onBox(rect: Rect, startedAt: number): void;
}

export class FootprintMap {
  readonly map: maplibregl.Map;
  boxMode = false;
  private shown = new Set<number>();

  constructor(container: HTMLElement, handlers: Handlers) {
    this.map = new maplibregl.Map({
      container,
      style: { version: 8, sources: {}, layers: [{ id: "bg", type: "background", paint: { "background-color": "#f4f4f1" } }] },
      center: [0, 20],
      zoom: 1,
      boxZoom: false, // shift-drag selects here
      dragRotate: false, // north-up keeps a screen box equal to a longitude/latitude box
      pitchWithRotate: false,
      touchPitch: false,
      attributionControl: { compact: true },
    });
    this.map.touchZoomRotate.disableRotation();
    this.map.keyboard.disableRotation();
    this.map.addControl(new maplibregl.NavigationControl({ showCompass: false }));
    this.map.on("click", (e) => handlers.onClick(e.lngLat.lng, e.lngLat.lat, e.originalEvent.timeStamp));
    this.map.on("mousedown", (e) => {
      if (e.originalEvent.button !== 0 || !(this.boxMode || e.originalEvent.shiftKey)) return;
      e.preventDefault(); // stops the map panning
      this.dragBox(e.point, handlers);
    });
  }

  private dragBox(start: maplibregl.Point, handlers: Handlers) {
    const host = this.map.getCanvasContainer();
    const div = document.createElement("div");
    div.style.cssText = "position:absolute;border:2px solid #d55e00;background:#d55e0022;pointer-events:none";
    host.append(div);
    const at = (e: MouseEvent) => {
      const r = host.getBoundingClientRect();
      return { x: e.clientX - r.left, y: e.clientY - r.top };
    };
    const move = (e: MouseEvent) => {
      const p = at(e);
      div.style.left = `${Math.min(p.x, start.x)}px`;
      div.style.top = `${Math.min(p.y, start.y)}px`;
      div.style.width = `${Math.abs(p.x - start.x)}px`;
      div.style.height = `${Math.abs(p.y - start.y)}px`;
    };
    const up = (e: MouseEvent) => {
      window.removeEventListener("mousemove", move);
      window.removeEventListener("mouseup", up);
      div.remove();
      const p = at(e);
      if (Math.hypot(p.x - start.x, p.y - start.y) < 4) return; // a plain click; the click handler has it
      const a = this.map.unproject([Math.min(p.x, start.x), Math.max(p.y, start.y)]);
      const b = this.map.unproject([Math.max(p.x, start.x), Math.min(p.y, start.y)]);
      handlers.onBox([a.lng, a.lat, b.lng, b.lat], e.timeStamp);
    };
    window.addEventListener("mousemove", move);
    window.addEventListener("mouseup", up);
  }

  /** Resolves when the map has drawn everything in view. */
  async show(data: Loaded): Promise<void> {
    const { map } = this;
    if (!map.isStyleLoaded()) await map.once("load");
    for (const id of ["fill", "outline"]) if (map.getLayer(id)) map.removeLayer(id);
    if (map.getSource(SOURCE)) map.removeSource(SOURCE);
    this.shown.clear();
    const selected: maplibregl.ExpressionSpecification = ["boolean", ["feature-state", "selected"], false];
    map.fitBounds(data.index.bounds, { padding: 20, animate: false });
    map.addSource(SOURCE, {
      type: "geojson",
      // Attributes stay on the page; the map only needs shapes and a number to refer back by.
      data: {
        type: "FeatureCollection",
        features: data.features.map((f, id) => ({ type: "Feature", id, properties: {}, geometry: f.geometry })),
      },
      maxzoom: 16,
      buffer: 8,
      tolerance: TOLERANCE,
    });
    map.addLayer({
      id: "fill",
      type: "fill",
      source: SOURCE,
      paint: { "fill-color": ["case", selected, "#d55e00", "#5b7f95"], "fill-antialias": false },
    });
    map.addLayer({
      id: "outline",
      type: "line",
      source: SOURCE,
      minzoom: 14,
      paint: { "line-color": ["case", selected, "#7a3500", "#2f4858"], "line-width": 1 },
    });
    await map.once("idle");
    this.waitForGpu();
  }

  /** Reading one pixel back blocks until drawing has really finished, so timings include it. */
  private waitForGpu() {
    const gl = this.map.getCanvas().getContext("webgl2");
    gl?.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, new Uint8Array(4));
  }

  /** Changes only the buildings whose state differs, then resolves after the next painted frame. */
  async highlight(selection: ReadonlySet<number>): Promise<void> {
    for (const id of this.shown) if (!selection.has(id)) this.map.setFeatureState({ source: SOURCE, id }, { selected: false });
    for (const id of selection) if (!this.shown.has(id)) this.map.setFeatureState({ source: SOURCE, id }, { selected: true });
    this.shown = new Set(selection);
    if (!this.map.getSource(SOURCE)) return;
    this.map.triggerRepaint();
    await this.map.once("render");
    this.waitForGpu();
    await new Promise((r) => requestAnimationFrame(() => setTimeout(r)));
  }

  setBaseMap(url: string, attribution: string) {
    const { map } = this;
    if (map.getLayer("base")) map.removeLayer("base");
    if (map.getSource("base")) map.removeSource("base");
    if (!url) return;
    map.addSource("base", { type: "raster", tiles: [url], tileSize: 256, attribution });
    map.addLayer({ id: "base", type: "raster", source: "base" }, map.getLayer("fill") ? "fill" : undefined);
  }
}
