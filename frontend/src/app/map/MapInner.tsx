"use client";

import "leaflet/dist/leaflet.css";
import { useEffect, useMemo, useState, useCallback, useRef } from "react";
import { useSearchParams } from "next/navigation";
import type { GeoJsonObject, FeatureCollection, Feature } from "geojson";
import { CircleMarker, GeoJSON, MapContainer, TileLayer, useMap, ZoomControl } from "react-leaflet";
import L from "leaflet";
import type { Layer, LeafletMouseEvent, LatLngBounds } from "leaflet";
import {
  FiltersSidebar,
  MunicipalityDrawer,
  MapLegend,
  CompareBar,
  ZoneLayer,
  RegionBoundaries,
  type FiltersState,
  type MetricType,
  type MunicipalityData,
} from "@/components/map";
import { CommandPalette } from "@/components/map/CommandPalette";

// Regions eligible for 7% flat tax regime for foreign pensioners
// ("Regime fiscale agevolato per i pensionati esteri")
//
// Legislative sources:
// - Law 145/2018 (Legge di Bilancio 2019), Art. 1, paragraphs 273-274: Southern Italy path
// - Decree 189/2016: Sisma 2016 earthquake zone municipalities (Lazio, Marche, Umbria, Abruzzo)
//
// Eligibility is now database-driven (mart.flat_tax_eligibility) to include:
// - Southern Italy (Mezzogiorno) regions with population < 20,000
// - 2016 earthquake zone municipalities in central Italy
//
// This fallback set is only used if database data hasn't loaded yet.
// Region codes are standard ISTAT codes.
const FLAT_TAX_ELIGIBLE_REGIONS = new Set([
  "13", // Abruzzo
  "14", // Molise
  "15", // Campania
  "16", // Puglia
  "17", // Basilicata
  "18", // Calabria
  "19", // Sicilia
  "20", // Sardegna
]);

// Color scales for different metrics
// fixedRange: Use fixed min/max instead of data-driven range (matches MapLegend config)
const COLOR_SCALES: Record<MetricType, { stops: number[][]; noData: string; fixedRange?: { min: number; max: number }; symmetric?: boolean }> = {
  value_mid_eur_sqm: {
    stops: [
      [7, 21, 37],     // Very dark navy (low values)
      [26, 58, 92],
      [61, 122, 158],
      [109, 184, 214],
      [184, 224, 236], // Light cyan (high values)
    ],
    noData: "#2a2d35",
  },
  rent_mid_eur_sqm_month: {
    stops: [
      [240, 249, 232],  // Light green (low rent)
      [186, 228, 188],
      [123, 204, 196],
      [67, 162, 202],
      [8, 104, 172],    // Deep blue (high rent)
    ],
    noData: "#2a2d35",
  },
  gross_yield_pct: {
    stops: [
      [254, 240, 217],  // Cream (low yield)
      [253, 204, 138],
      [252, 141, 89],
      [227, 74, 51],
      [179, 0, 0],      // Deep red (high yield)
    ],
    noData: "#2a2d35",
    fixedRange: { min: 2, max: 8 }, // Fixed range for consistent colors (typical Italian yields)
  },
  price_variance_pct: {
    stops: [
      [26, 152, 80],    // Green (low variance - stable pricing)
      [145, 207, 96],
      [255, 255, 191],  // Yellow (moderate)
      [252, 141, 89],
      [215, 48, 39],    // Red (high variance - uncertain)
    ],
    noData: "#2a2d35",
    // Dynamic range - uses viewport data for full color spectrum
  },
  forecast_appreciation_pct: {
    stops: [
      [127, 29, 29],   // Deep red (negative)
      [180, 83, 9],
      [229, 231, 235], // Neutral
      [22, 163, 74],
      [22, 101, 52],   // Deep green (positive)
    ],
    noData: "#2a2d35",
    fixedRange: { min: -10, max: 10 },
  },
  forecast_gross_yield_pct: {
    stops: [
      [254, 243, 199],
      [252, 211, 77],
      [245, 158, 11],
      [217, 119, 6],
      [146, 64, 14],
    ],
    noData: "#2a2d35",
    fixedRange: { min: 0, max: 10 },
  },
  opportunity_score: {
    stops: [
      [26, 26, 46],
      [74, 63, 107],
      [196, 120, 92],  // Terracotta
      [232, 196, 160],
      [245, 235, 224],
    ],
    noData: "#2a2d35",
    fixedRange: { min: 0, max: 100 },
  },
  confidence_score: {
    stops: [
      [55, 65, 81],
      [75, 85, 99],
      [107, 114, 128],
      [156, 163, 175],
      [209, 213, 219],
    ],
    noData: "#2a2d35",
    fixedRange: { min: 0, max: 100 },
  },
  foreign_ratio: {
    stops: [
      [240, 249, 255],  // Very light blue (low %)
      [186, 230, 253],
      [56, 189, 248],   // Sky blue (medium %)
      [2, 132, 199],    // Blue (higher %)
      [7, 89, 133],     // Deep blue (highest %)
    ],
    noData: "#2a2d35",
    fixedRange: { min: 0, max: 25 },
  },
  population_growth_rate: {
    stops: [
      [180, 50, 50],    // Dark red (declining fast)
      [220, 120, 100],  // Light red (declining)
      [180, 180, 180],  // Neutral gray (0% change)
      [100, 180, 100],  // Light green (growing)
      [50, 140, 50],    // Dark green (growing fast)
    ],
    noData: "#2a2d35",
    // No fixedRange - use dynamic range based on viewport data
  },
  value_pct_change: {
    stops: [
      [215, 48, 39],    // Deep red (large decline)
      [252, 141, 89],   // Orange-red (moderate decline)
      [168, 168, 168],  // Neutral gray (stable)
      [145, 207, 96],   // Light green (moderate growth)
      [26, 152, 80],    // Deep green (large growth)
    ],
    noData: "#2a2d35",
    // No fixedRange - use dynamic symmetric range centered on zero
    symmetric: true, // Flag for diverging scales that need zero-centered range
  },
};

// Dark map tiles - Esri Canvas Dark Gray (free, no API key required)
const DARK_TILES = "https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}";
const DARK_LABELS = "https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}";
const DARK_ATTRIBUTION =
  '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors &copy; <a href="https://www.esri.com/">Esri</a>';

interface MapControllerProps {
  center?: [number, number];
  zoom?: number;
  onZoomChange?: (zoom: number) => void;
  onCenterChange?: (center: [number, number]) => void;
  onBoundsChange?: (bounds: LatLngBounds) => void;
}

function MapController({ center, zoom, onZoomChange, onCenterChange, onBoundsChange }: MapControllerProps) {
  const map = useMap();

  useEffect(() => {
    if (center && zoom) {
      map.flyTo(center, zoom, { duration: 0.8 });
    }
  }, [map, center, zoom]);

  useEffect(() => {
    const handleZoom = () => {
      onZoomChange?.(map.getZoom());
    };

    const handleMove = () => {
      const c = map.getCenter();
      onCenterChange?.([c.lat, c.lng]);
      onBoundsChange?.(map.getBounds());
    };

    map.on("zoomend", handleZoom);
    map.on("moveend", handleMove);
    // Call once on mount to sync initial state
    handleZoom();
    handleMove();

    return () => {
      map.off("zoomend", handleZoom);
      map.off("moveend", handleMove);
    };
  }, [map, onZoomChange, onCenterChange, onBoundsChange]);

  return null;
}

// Component to capture map ref and handle drag tooltip cleanup
function MapRefCapture({
  mapRef,
  activeTooltipLayerRef,
}: {
  mapRef: React.MutableRefObject<L.Map | null>;
  activeTooltipLayerRef: React.MutableRefObject<Layer | null>;
}) {
  const map = useMap();

  useEffect(() => {
    mapRef.current = map;
  }, [map, mapRef]);

  // Close active tooltip when map drag/zoom starts to prevent stuck tooltips
  useEffect(() => {
    const closeAllTooltips = () => {
      // Close tracked tooltip
      if (activeTooltipLayerRef.current) {
        activeTooltipLayerRef.current.closeTooltip();
        activeTooltipLayerRef.current = null;
      }
      // Also close any tooltip on the map (catches orphaned ones)
      try {
        map.closeTooltip();
      } catch {
        // Ignore errors if no tooltip is open
      }
    };

    map.on("dragstart", closeAllTooltips);
    map.on("zoomstart", closeAllTooltips);
    // Also close on regular clicks (user clicking elsewhere)
    map.on("click", closeAllTooltips);

    return () => {
      map.off("dragstart", closeAllTooltips);
      map.off("zoomstart", closeAllTooltips);
      map.off("click", closeAllTooltips);
    };
  }, [map, activeTooltipLayerRef]);

  return null;
}

// Component to handle initial focus on a specific municipality from URL
interface FocusHandlerProps {
  municipalityId: string | null;
  geojson: FeatureCollection | null;
  onFocused: (municipalityId: string) => void;
  shouldFocus: boolean;
  onFocusComplete: (municipalityId: string) => void;
}

function FocusHandler({ municipalityId, geojson, onFocused, shouldFocus, onFocusComplete }: FocusHandlerProps) {
  const map = useMap();

  useEffect(() => {
    if (!municipalityId || !geojson || !shouldFocus) return;

    // Find the feature for this municipality
    const feature = geojson.features.find(
      (f) => f.properties?.municipality_id === municipalityId
    );

    if (!feature || !feature.geometry) {
      onFocusComplete(municipalityId); // Mark as complete even if not found to prevent retrying
      return;
    }

    // Calculate bounds from geometry
    const coords: number[][] = [];
    const geometry = feature.geometry;

    if (geometry.type === "Polygon") {
      coords.push(...(geometry.coordinates[0] as number[][]));
    } else if (geometry.type === "MultiPolygon") {
      for (const polygon of geometry.coordinates) {
        coords.push(...(polygon[0] as number[][]));
      }
    }

    if (coords.length === 0) {
      onFocusComplete(municipalityId);
      return;
    }

    // Calculate bounds (coords are [lng, lat])
    let minLng = Infinity, maxLng = -Infinity, minLat = Infinity, maxLat = -Infinity;
    for (const [lng, lat] of coords) {
      if (lng < minLng) minLng = lng;
      if (lng > maxLng) maxLng = lng;
      if (lat < minLat) minLat = lat;
      if (lat > maxLat) maxLat = lat;
    }

    // Create Leaflet bounds (uses [lat, lng] order)
    const bounds = L.latLngBounds(
      [minLat, minLng],
      [maxLat, maxLng]
    );

    // Fly to the bounds with padding
    map.flyToBounds(bounds, {
      padding: [50, 50],
      duration: 0.8,
      maxZoom: 12,
    });

    // Set the focused municipality
    onFocused(municipalityId);
    onFocusComplete(municipalityId);
  }, [municipalityId, geojson, map, onFocused, shouldFocus, onFocusComplete]);

  return null;
}

// Check if a point is inside a polygon using ray casting algorithm
// Point-in-polygon using ray casting algorithm
// Uses x/y coordinates (GeoJSON order: [lng, lat] = [x, y])
function pointInPolygon(x: number, y: number, polygon: number[][]): boolean {
  let inside = false;

  for (let i = 0, j = polygon.length - 1; i < polygon.length; j = i++) {
    const xi = polygon[i][0], yi = polygon[i][1];
    const xj = polygon[j][0], yj = polygon[j][1];

    if (((yi > y) !== (yj > y)) && (x < (xj - xi) * (y - yi) / (yj - yi) + xi)) {
      inside = !inside;
    }
  }

  return inside;
}

// Find municipality at a given point
// Input point is [lat, lng] (Leaflet order), GeoJSON uses [lng, lat]
function findMunicipalityAtPoint(
  point: [number, number],
  geojson: FeatureCollection | null
): string | null {
  if (!geojson?.features) return null;

  // Convert from Leaflet [lat, lng] to GeoJSON [lng, lat] order
  const [lat, lng] = point;
  const x = lng;
  const y = lat;

  for (const feature of geojson.features) {
    const geometry = feature.geometry;
    if (!geometry) continue;

    const municipalityId = feature.properties?.municipality_id as string | undefined;
    if (!municipalityId) continue;

    if (geometry.type === "Polygon") {
      const coords = geometry.coordinates[0] as number[][];
      if (pointInPolygon(x, y, coords)) {
        return municipalityId;
      }
    } else if (geometry.type === "MultiPolygon") {
      for (const polygon of geometry.coordinates) {
        const coords = polygon[0] as number[][];
        if (pointInPolygon(x, y, coords)) {
          return municipalityId;
        }
      }
    }
  }

  return null;
}

export function MapInner() {
  // URL parameters for hidden features and focus
  const searchParams = useSearchParams();
  const showHiddenMetrics = searchParams.get("arson") === "true";
  const focusParam = searchParams.get("focus");

  // State
  const [geojson, setGeojson] = useState<GeoJsonObject | null>(null);
  const [valuesByMunicipality, setValuesByMunicipality] = useState<
    Record<string, number | null | undefined>
  >({});
  const [loading, setLoading] = useState(true);
  const [loadingProgress, setLoadingProgress] = useState({ percent: 0, stage: "Initializing..." });
  const [availablePeriodsCount, setAvailablePeriodsCount] = useState(4); // Default to 4, will be updated from API
  const [latestPeriod, setLatestPeriod] = useState<string | null>(null); // Latest available data period (e.g., "2025H2")
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [selectedMunicipality, setSelectedMunicipality] = useState<MunicipalityData | null>(null);
  const [drawerOpen, setDrawerOpen] = useState(false);

  // Zone layer state
  const [currentZoom, setCurrentZoom] = useState(6);
  const [mapCenter, setMapCenter] = useState<[number, number]>([41.8719, 12.5674]);
  const [mapBounds, setMapBounds] = useState<LatLngBounds | null>(null);
  const [focusedMunicipalityId, setFocusedMunicipalityId] = useState<string | null>(null);
  const [autoDetectedMunicipalityId, setAutoDetectedMunicipalityId] = useState<string | null>(null);
  const [lastFocusedParam, setLastFocusedParam] = useState<string | null>(null);

  // Track if we need to focus (when focusParam exists and differs from last focused)
  const shouldFocus = focusParam !== null && focusParam !== lastFocusedParam;

  // Compare state
  const [compareList, setCompareList] = useState<MunicipalityData[]>([]);

  // Command palette state
  const [commandPaletteOpen, setCommandPaletteOpen] = useState(false);
  const [userLocation, setUserLocation] = useState<[number, number] | null>(null);

  // Flat tax eligibility from database (includes Sisma 2016 municipalities)
  const [flatTaxEligibility, setFlatTaxEligibility] = useState<
    Record<string, string> // municipality_id -> eligibility_reason
  >({});
  const mapRef = useRef<L.Map | null>(null);

  // Track active tooltip layer to prevent ghost tooltips
  const activeTooltipLayerRef = useRef<Layer | null>(null);

  // Track pending zoom after region/province change
  const pendingZoomRef = useRef<{ type: 'region' | 'province' | 'clear' } | null>(null);

  const handleAddToCompare = useCallback((municipality: MunicipalityData) => {
    setCompareList((prev) => {
      // Don't add if already in list or at max capacity
      if (prev.some((m) => m.municipalityId === municipality.municipalityId)) {
        return prev;
      }
      if (prev.length >= 5) {
        return prev;
      }
      return [...prev, municipality];
    });
  }, []);

  const handleRemoveFromCompare = useCallback((id: string) => {
    setCompareList((prev) => prev.filter((m) => m.municipalityId !== id));
  }, []);

  const handleClearCompare = useCallback(() => {
    setCompareList([]);
  }, []);

  const isInCompareList = useMemo(
    () => (id: string) => compareList.some((m) => m.municipalityId === id),
    [compareList]
  );

  // Filters state
  const [filters, setFilters] = useState<FiltersState>({
    metric: "value_mid_eur_sqm",
    region: null,
    province: null,
    propertySegment: "residential",
    showFlatTaxEligible: false,
    semestersToAverage: 1,
  });

  // Regions (static list - 20 Italian regions, alphabetized)
  const [regions] = useState<{ code: string; name: string }[]>([
    { code: "13", name: "Abruzzo" },
    { code: "17", name: "Basilicata" },
    { code: "18", name: "Calabria" },
    { code: "15", name: "Campania" },
    { code: "08", name: "Emilia-Romagna" },
    { code: "06", name: "Friuli-Venezia Giulia" },
    { code: "12", name: "Lazio" },
    { code: "07", name: "Liguria" },
    { code: "03", name: "Lombardia" },
    { code: "11", name: "Marche" },
    { code: "14", name: "Molise" },
    { code: "01", name: "Piemonte" },
    { code: "16", name: "Puglia" },
    { code: "20", name: "Sardegna" },
    { code: "19", name: "Sicilia" },
    { code: "09", name: "Toscana" },
    { code: "04", name: "Trentino-Alto Adige" },
    { code: "10", name: "Umbria" },
    { code: "02", name: "Valle d'Aosta" },
    { code: "05", name: "Veneto" },
  ]);

  // Provinces (fetched from API)
  const [provinces, setProvinces] = useState<{ code: string; name: string; regionCode: string }[]>([]);

  // Command palette keyboard shortcut (⌘K / Ctrl+K)
  useEffect(() => {
    const handleKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key === "k") {
        e.preventDefault();
        setCommandPaletteOpen(true);
      }
    };

    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, []);

  // Fetch provinces from API on mount
  useEffect(() => {
    async function fetchProvinces() {
      try {
        const res = await fetch("/api/filters/provinces");
        if (res.ok) {
          const data = await res.json();
          setProvinces(data.provinces || []);
        }
      } catch (err) {
        console.error("Failed to fetch provinces:", err);
      }
    }
    fetchProvinces();
  }, []);

  // Handle zoom to location bounds from command palette
  const handleZoomToBounds = useCallback((bounds: [[number, number], [number, number]]) => {
    if (mapRef.current) {
      const leafletBounds = L.latLngBounds(bounds[0], bounds[1]);
      mapRef.current.flyToBounds(leafletBounds, {
        padding: [50, 50],
        duration: 0.8,
        maxZoom: 12,
      });
    }
  }, []);

  const handleFlyToCoords = useCallback((lat: number, lng: number, zoom: number) => {
    if (mapRef.current) {
      mapRef.current.flyTo([lat, lng], zoom, { duration: 0.8 });
    }
  }, []);

  const handleUserLocation = useCallback((lat: number, lng: number) => {
    setUserLocation([lat, lng]);
  }, []);

  // Load data
  useEffect(() => {
    let cancelled = false;

    async function loadGeoJSON(): Promise<GeoJsonObject> {
      // OPTIMIZATION: Use static file for full Italy view (instant load)
      // Only hit the API when filtering by region/province
      if (!filters.region && !filters.province) {
        const staticRes = await fetch("/demo/municipalities.geojson");
        if (staticRes.ok) {
          return (await staticRes.json()) as GeoJsonObject;
        }
      }

      // For filtered views, use the API to get just the relevant municipalities
      try {
        const params = new URLSearchParams({ simplified: "true" });
        if (filters.region) params.set("region", filters.region);
        if (filters.province) params.set("province", filters.province);

        const realRes = await fetch(`/api/map/geojson?${params}`);

        if (realRes.ok) {
          const data = (await realRes.json()) as FeatureCollection;
          const hasRealGeometries =
            data.features &&
            data.features.length > 0 &&
            data.features.some((f) => f.geometry !== null);

          if (hasRealGeometries) {
            return data;
          }
        }
      } catch (e) {
        console.warn("Failed to load filtered geometries, falling back to static:", e);
      }

      // Fallback to static file and filter client-side if needed
      const staticRes = await fetch("/demo/municipalities.geojson");
      if (!staticRes.ok) throw new Error("Failed to load static geojson");
      const allData = (await staticRes.json()) as FeatureCollection;

      // Client-side filtering for region/province
      if (filters.region || filters.province) {
        allData.features = allData.features.filter((f) => {
          if (filters.province && f.properties?.province_code !== filters.province) return false;
          if (filters.region && f.properties?.region_code !== filters.region) return false;
          return true;
        });
      }

      return allData;
    }

    async function load() {
      setLoading(true);
      // Clear old values immediately to force GeoJSON re-render with fresh data
      // This prevents stale colors when switching metrics with same municipality count
      setValuesByMunicipality({});
      setLoadingProgress({ percent: 5, stage: "Loading map boundaries..." });

      // Track completion of parallel fetches
      let geoComplete = false;
      let valuesComplete = false;

      const updateProgress = () => {
        if (geoComplete && valuesComplete) {
          setLoadingProgress({ percent: 95, stage: "Rendering map..." });
        } else if (geoComplete) {
          setLoadingProgress({ percent: 70, stage: "Loading property data..." });
        } else if (valuesComplete) {
          setLoadingProgress({ percent: 50, stage: "Processing boundaries..." });
        }
      };

      // Fetch with retry logic for transient Supabase connection issues
      const fetchWithRetry = async (url: string, retries = 3): Promise<Response> => {
        for (let attempt = 1; attempt <= retries; attempt++) {
          try {
            const res = await fetch(url);
            if (res.ok || attempt === retries) return res;
            // Retry on 5xx errors (server/connection issues)
            if (res.status >= 500) {
              console.warn(`Fetch attempt ${attempt} failed with ${res.status}, retrying...`);
              await new Promise(r => setTimeout(r, 500 * attempt)); // Exponential backoff
              continue;
            }
            return res; // Don't retry 4xx errors
          } catch (err) {
            if (attempt === retries) throw err;
            console.warn(`Fetch attempt ${attempt} failed with network error, retrying...`);
            await new Promise(r => setTimeout(r, 500 * attempt));
          }
        }
        throw new Error("Fetch failed after retries");
      };

      const [geo, valuesRes] = await Promise.all([
        loadGeoJSON().then((result) => {
          geoComplete = true;
          updateProgress();
          return result;
        }),
        fetchWithRetry(
          `/api/map/layer?metric=${filters.metric}&horizonMonths=12&segment=${filters.propertySegment}&semesters=${filters.semestersToAverage}${filters.metric === "value_pct_change" && filters.valueChangePeriod !== undefined ? `&changeYears=${filters.valueChangePeriod}` : ""}`
        ).then((res) => {
          valuesComplete = true;
          updateProgress();
          return res;
        }),
      ]);

      if (!valuesRes.ok) {
        const errorText = await valuesRes.text().catch(() => "Unknown error");
        throw new Error(`Failed to load layer values (${valuesRes.status}): ${errorText.slice(0, 200)}`);
      }

      setLoadingProgress({ percent: 85, stage: "Processing data..." });

      const layer = (await valuesRes.json()) as {
        features?: { municipalityId: string; value: number | null }[];
        availablePeriodsCount?: number;
        latestPeriod?: string;
      };

      if (cancelled) return;

      setGeojson(geo);
      setValuesByMunicipality(
        Object.fromEntries(
          (layer.features ?? []).map((f) => [f.municipalityId, f.value])
        )
      );
      // Update available periods count and latest period if provided
      if (layer.availablePeriodsCount !== undefined) {
        setAvailablePeriodsCount(layer.availablePeriodsCount);
      }
      if (layer.latestPeriod) {
        setLatestPeriod(layer.latestPeriod);
      }
      setLoadingProgress({ percent: 100, stage: "Complete" });
      setLoading(false);
    }

    load().catch((e) => {
      console.error(e);
      if (!cancelled) {
        setGeojson(null);
        setValuesByMunicipality({});
        setLoading(false);
      }
    });

    return () => {
      cancelled = true;
    };
  }, [filters.metric, filters.region, filters.province, filters.propertySegment, filters.semestersToAverage, filters.valueChangePeriod]);

  // Set pending zoom when region/province filter changes
  const prevRegionRef = useRef<string | null | undefined>(undefined);
  const prevProvinceRef = useRef<string | null | undefined>(undefined);

  useEffect(() => {
    // Skip on initial mount
    if (prevRegionRef.current === undefined) {
      prevRegionRef.current = filters.region;
      prevProvinceRef.current = filters.province;
      return;
    }

    const regionChanged = filters.region !== prevRegionRef.current;
    const provinceChanged = filters.province !== prevProvinceRef.current;

    prevRegionRef.current = filters.region;
    prevProvinceRef.current = filters.province;

    if (!regionChanged && !provinceChanged) return;

    // Set pending zoom - will be executed after new GeoJSON loads
    if (!filters.region && !filters.province) {
      pendingZoomRef.current = { type: 'clear' };
    } else if (filters.province) {
      pendingZoomRef.current = { type: 'province' };
    } else {
      pendingZoomRef.current = { type: 'region' };
    }
  }, [filters.region, filters.province]);

  // Execute pending zoom after GeoJSON loads
  useEffect(() => {
    if (!pendingZoomRef.current || !mapRef.current) return;

    const pending = pendingZoomRef.current;
    pendingZoomRef.current = null; // Consume the pending zoom

    // If clearing, zoom to Italy
    if (pending.type === 'clear') {
      mapRef.current.flyTo([41.8719, 12.5674], 6, { duration: 0.8 });
      return;
    }

    // Calculate bounds from the loaded GeoJSON
    if (!geojson) return;

    try {
      const geoJsonLayer = L.geoJSON(geojson as GeoJsonObject);
      const bounds = geoJsonLayer.getBounds();

      if (bounds.isValid()) {
        mapRef.current.flyToBounds(bounds, {
          padding: [20, 20],
          duration: 0.8,
          maxZoom: pending.type === 'province' ? 13 : 11,
        });
      }
    } catch (e) {
      console.warn("Failed to calculate bounds for zoom:", e);
    }
  }, [geojson]);

  // Fetch flat tax eligibility data from database (includes Sisma 2016 municipalities)
  useEffect(() => {
    if (!filters.showFlatTaxEligible) return;

    async function loadEligibility() {
      try {
        const res = await fetch("/api/map/flat-tax-eligibility");
        if (!res.ok) {
          console.warn("Failed to load flat tax eligibility data");
          return;
        }
        const data = await res.json();
        const eligibilityMap: Record<string, string> = {};
        for (const item of data.municipalities || []) {
          eligibilityMap[item.municipality_id] = item.eligibility_reason;
        }
        setFlatTaxEligibility(eligibilityMap);
      } catch (err) {
        console.error("Error loading flat tax eligibility:", err);
      }
    }

    loadEligibility();
  }, [filters.showFlatTaxEligible]);

  // Get visible municipality IDs based on current map bounds
  const visibleMunicipalityIds = useMemo(() => {
    if (!mapBounds || !geojson || geojson.type !== "FeatureCollection") {
      return null; // Return null to indicate we should use all values
    }

    const fc = geojson as FeatureCollection;
    const visibleIds = new Set<string>();

    for (const feature of fc.features) {
      const id = feature.properties?.municipality_id as string | undefined;
      if (!id || !feature.geometry) continue;

      // Check if the feature's bounding box intersects with the map bounds
      // For simplicity, we check if the feature's centroid is within bounds
      // or if any point of the geometry is within bounds
      const geometry = feature.geometry;
      let isVisible = false;

      if (geometry.type === "Polygon") {
        const coords = geometry.coordinates[0] as number[][];
        for (const [lng, lat] of coords) {
          if (mapBounds.contains([lat, lng])) {
            isVisible = true;
            break;
          }
        }
      } else if (geometry.type === "MultiPolygon") {
        outer: for (const polygon of geometry.coordinates) {
          const coords = polygon[0] as number[][];
          for (const [lng, lat] of coords) {
            if (mapBounds.contains([lat, lng])) {
              isVisible = true;
              break outer;
            }
          }
        }
      }

      if (isVisible) {
        visibleIds.add(id);
      }
    }

    return visibleIds.size > 0 ? visibleIds : null;
  }, [geojson, mapBounds]);

  // Calculate value domain from visible municipalities only
  const valueDomain = useMemo(() => {
    // Metrics where 0 means "no data" (e.g., earthquake zones with no market)
    const zeroMeansNoData = ["value_mid_eur_sqm", "rent_mid_eur_sqm_month", "gross_yield_pct"];
    const excludeZero = zeroMeansNoData.includes(filters.metric);

    let vals: number[];

    if (visibleMunicipalityIds) {
      // Filter to only visible municipalities
      vals = Array.from(visibleMunicipalityIds)
        .map((id) => valuesByMunicipality[id])
        .filter((v): v is number => typeof v === "number" && Number.isFinite(v) && (!excludeZero || v !== 0))
        .sort((a, b) => a - b);
    } else {
      // Fall back to all values
      vals = Object.values(valuesByMunicipality)
        .filter((v): v is number => typeof v === "number" && Number.isFinite(v) && (!excludeZero || v !== 0))
        .sort((a, b) => a - b);
    }

    if (vals.length === 0) return { min: 0, max: 0 };

    // Use percentile-based range to exclude outliers
    // This prevents a single extreme value from stretching the entire color scale
    const p5Index = Math.floor(vals.length * 0.05);
    const p95Index = Math.min(Math.ceil(vals.length * 0.95), vals.length - 1);

    let min = vals.length > 20 ? vals[p5Index] : vals[0];
    let max = vals.length > 20 ? vals[p95Index] : vals[vals.length - 1];

    // For symmetric/diverging scales (like value change), center around zero
    // This ensures the neutral color (gray) is at exactly 0%
    const scale = COLOR_SCALES[filters.metric];
    if (scale.symmetric) {
      const absMax = Math.max(Math.abs(min), Math.abs(max));
      // Round up to a nice number for cleaner legend, but keep it tight
      const niceMax = absMax <= 3 ? Math.ceil(absMax)
        : absMax <= 5 ? Math.ceil(absMax)
        : absMax <= 10 ? Math.ceil(absMax / 2) * 2
        : absMax <= 20 ? Math.ceil(absMax / 5) * 5
        : Math.ceil(absMax / 10) * 10;
      min = -niceMax;
      max = niceMax;
    }

    return { min, max };
  }, [valuesByMunicipality, visibleMunicipalityIds, filters.metric]);

  // Color function
  const colorFor = useCallback(
    (v: number | null | undefined) => {
      const scale = COLOR_SCALES[filters.metric];
      if (typeof v !== "number" || !Number.isFinite(v)) return scale.noData;

      // Treat 0 as "no data" for metrics where 0 is not a valid value
      // (e.g., earthquake-devastated areas where OMI reports €0/sqm)
      const zeroMeansNoData = ["value_mid_eur_sqm", "rent_mid_eur_sqm_month", "gross_yield_pct"];
      if (v === 0 && zeroMeansNoData.includes(filters.metric)) return scale.noData;

      // Use fixed range if defined, otherwise fall back to data-driven range
      const min = scale.fixedRange?.min ?? valueDomain.min;
      const max = scale.fixedRange?.max ?? valueDomain.max;
      if (max === min) return scale.noData;

      const t = Math.max(0, Math.min(1, (v - min) / (max - min)));
      const { stops } = scale;

      // Interpolate between stops
      const scaledT = t * (stops.length - 1);
      const lowerIdx = Math.floor(scaledT);
      const upperIdx = Math.min(lowerIdx + 1, stops.length - 1);
      const localT = scaledT - lowerIdx;

      const rgb = stops[lowerIdx].map((c, i) =>
        Math.round(c + (stops[upperIdx][i] - c) * localT)
      );

      return `rgb(${rgb[0]}, ${rgb[1]}, ${rgb[2]})`;
    },
    [filters.metric, valueDomain]
  );

  // Check if municipality is eligible for 7% flat tax
  // Now uses database-driven eligibility which includes:
  // - Southern Italy (Mezzogiorno) regions with population < 20,000
  // - Sisma 2016 earthquake zone municipalities (Lazio, Marche, Umbria) with population < 20,000
  const isFlatTaxEligible = useCallback((feature: Feature | undefined): boolean => {
    if (!feature?.properties) return false;
    const municipalityId = feature.properties.municipality_id as string | undefined;

    // Use database-driven eligibility if available
    if (municipalityId && Object.keys(flatTaxEligibility).length > 0) {
      return municipalityId in flatTaxEligibility;
    }

    // Fallback to region-based check if database data not loaded yet
    const regionCode = feature.properties.region_code as string | undefined;
    const population = feature.properties.population as number | null | undefined;
    const inEligibleRegion = regionCode ? FLAT_TAX_ELIGIBLE_REGIONS.has(regionCode.padStart(2, "0")) : false;
    const populationEligible = population === null || population === undefined || population < 20000;
    return inEligibleRegion && populationEligible;
  }, [flatTaxEligibility]);

  // Check if municipality is in a flat tax eligible region or zone
  // Returns true for Southern Italy OR Sisma 2016 zone municipalities
  const isInEligibleRegion = useCallback((feature: Feature | undefined): boolean => {
    if (!feature?.properties) return false;
    const municipalityId = feature.properties.municipality_id as string | undefined;

    // If in database, it's in an eligible region/zone
    if (municipalityId && Object.keys(flatTaxEligibility).length > 0) {
      return municipalityId in flatTaxEligibility;
    }

    // Fallback to Southern Italy region check
    const regionCode = feature.properties.region_code as string | undefined;
    return regionCode ? FLAT_TAX_ELIGIBLE_REGIONS.has(regionCode.padStart(2, "0")) : false;
  }, [flatTaxEligibility]);

  // Style function for GeoJSON
  const style = useCallback(
    (feature: Feature | undefined) => {
      const id = feature?.properties?.municipality_id as string | undefined;
      const v = id ? valuesByMunicipality[id] : null;

      // Base style with metric-based fill color
      const baseStyle = {
        color: "rgba(255, 255, 255, 0.2)",
        weight: 0.5,
        fillColor: colorFor(v),
        fillOpacity: 0.65,
      };

      // When flat tax overlay is enabled, add colored border for eligible municipalities
      if (filters.showFlatTaxEligible) {
        const isEligible = isFlatTaxEligible(feature);
        const eligibilityReason = id ? flatTaxEligibility[id] : undefined;

        if (isEligible && eligibilityReason) {
          // Determine border color based on eligibility type
          let borderColor: string;
          let borderWeight: number = 2.5;

          if (eligibilityReason.includes("sisma_2009") && (eligibilityReason.includes("+2016") || eligibilityReason.includes("sisma_2016"))) {
            // Both Sisma 2009 AND 2016 - Red/Crimson border
            borderColor = "#dc2626";
            borderWeight = 3;
          } else if (eligibilityReason.includes("sisma_2009")) {
            // Sisma 2009 only - Purple/Violet border
            borderColor = "#a855f7";
          } else if (eligibilityReason.includes("sisma_2016")) {
            // Sisma 2016 only - Yellow/Gold border
            borderColor = "#eab308";
          } else {
            // Southern Italy only - Green border
            borderColor = "#22c55e";
          }

          return {
            ...baseStyle,
            color: borderColor,
            weight: borderWeight,
          };
        }
        // Non-eligible municipalities keep base style (no special border)
      }

      return baseStyle;
    },
    [valuesByMunicipality, colorFor, filters.showFlatTaxEligible, isFlatTaxEligible, flatTaxEligibility]
  );

  // Ref to always access the current style function (avoids stale closures)
  const styleRef = useRef(style);
  useEffect(() => {
    styleRef.current = style;
  }, [style]);

  // Clean up tooltips when GeoJSON data or metric changes to prevent ghost tooltips
  useEffect(() => {
    if (activeTooltipLayerRef.current) {
      activeTooltipLayerRef.current.closeTooltip();
      activeTooltipLayerRef.current = null;
    }
    // Also close any orphaned tooltips via the map ref
    try {
      mapRef.current?.closeTooltip();
    } catch {
      // Ignore errors if no tooltip is open
    }
    // Additionally, iterate through all open tooltips on the map and close them
    mapRef.current?.eachLayer((layer) => {
      if (layer instanceof L.Tooltip) {
        mapRef.current?.removeLayer(layer);
      }
      // Also close tooltips bound to layers
      if ('closeTooltip' in layer && typeof layer.closeTooltip === 'function') {
        try {
          (layer as L.Layer).closeTooltip();
        } catch {
          // Ignore errors
        }
      }
    });
  }, [geojson, valuesByMunicipality, filters.metric, filters.valueChangePeriod]);

  // Zoom change handler
  const handleZoomChange = useCallback((zoom: number) => {
    setCurrentZoom(zoom);
    // Clear focused municipality if zoomed out too far
    if (zoom < 10) {
      setFocusedMunicipalityId(null);
      setAutoDetectedMunicipalityId(null);
    }
  }, []);

  // Center change handler
  const handleCenterChange = useCallback((center: [number, number]) => {
    setMapCenter(center);
  }, []);

  // Bounds change handler
  const handleBoundsChange = useCallback((bounds: LatLngBounds) => {
    setMapBounds(bounds);
  }, []);

  // Auto-detect municipality at map center when zoomed in
  useEffect(() => {
    if (currentZoom < 11 || !geojson || geojson.type !== "FeatureCollection") {
      setAutoDetectedMunicipalityId(null);
      return;
    }

    const detected = findMunicipalityAtPoint(mapCenter, geojson as FeatureCollection);
    setAutoDetectedMunicipalityId(detected);
  }, [currentZoom, mapCenter, geojson]);

  // Effective municipality ID for zones: manual focus takes precedence over auto-detect
  const effectiveMunicipalityId = focusedMunicipalityId || autoDetectedMunicipalityId;

  // Click handler - fetches real data from API
  const handleFeatureClick = useCallback(
    async (feature: Feature) => {
      const props = feature.properties || {};
      const municipalityId = props.municipality_id || "";

      // Set focused municipality for zone display
      setFocusedMunicipalityId(municipalityId);

      // Use the already-loaded value from the map layer (same as tooltip)
      const mapValue = valuesByMunicipality[municipalityId];

      // Set initial data from feature properties and map layer value
      setSelectedMunicipality({
        municipalityId,
        name: props.name || props.municipality_id || "Unknown",
        provinceCode: props.province_code,
        regionCode: props.region_code,
        coastalFlag: props.coastal_flag,
        mountainFlag: props.mountain_flag,
        valueMidEurSqm: typeof mapValue === "number" ? mapValue : undefined,
      });
      setDrawerOpen(true);

      // Fetch full details from API
      try {
        const res = await fetch(
          `/api/municipality/${municipalityId}?segment=${filters.propertySegment}`
        );
        if (!res.ok) return;

        const data = await res.json();

        // Update with full data from API
        setSelectedMunicipality({
          municipalityId,
          name: data.municipality?.name || props.name || municipalityId,
          provinceCode: data.municipality?.provinceCode,
          provinceName: data.municipality?.provinceName,
          regionCode: data.municipality?.regionCode,
          regionName: data.municipality?.regionName,
          coastalFlag: data.municipality?.isCoastal,
          mountainFlag: data.municipality?.isMountain,
          // Values from historical data (latest semester)
          valueMidEurSqm: data.historicalValues?.[0]?.valueMidEurSqm ?? mapValue,
          valueMinEurSqm: data.historicalValues?.[0]?.valueMinEurSqm,
          valueMaxEurSqm: data.historicalValues?.[0]?.valueMaxEurSqm,
          // Historical values for sparkline chart
          historicalValues: data.historicalValues?.map((v: { periodId: string; valueMidEurSqm: number | null; valueMinEurSqm?: number | null; valueMaxEurSqm?: number | null; zonesWithData: number | null }) => ({
            periodId: v.periodId,
            valueMidEurSqm: v.valueMidEurSqm,
            valueMinEurSqm: v.valueMinEurSqm,
            valueMaxEurSqm: v.valueMaxEurSqm,
            zonesWithData: v.zonesWithData,
          })),
          // Forecasts
          forecastAppreciationPct: data.forecast?.appreciationPct,
          forecastGrossYieldPct: data.forecast?.grossYieldPct,
          opportunityScore: data.forecast?.opportunityScore,
          confidenceScore: data.forecast?.confidenceScore,
          // Demographics
          demographicsYear: data.demographics?.year,
          population: data.demographics?.totalPopulation,
          populationDensity: data.demographics?.populationDensity,
          youngRatio: data.demographics?.youngRatio,
          elderlyRatio: data.demographics?.elderlyRatio,
          foreignRatio: data.demographics?.foreignRatio,
          // Transactions (latest semester) - use municipal or fallback to provincial
          ntnTotal: data.historicalTransactions?.[0]?.ntnTotal
            ?? data.provincialTransactions?.[0]?.ntnTotal,
          ntnPer1000Pop: data.historicalTransactions?.[0]?.ntnPer1000Pop
            // Calculate from provincial data: use capoluogo NTN / population
            ?? (data.provincialTransactions?.[0]?.ntnCapoluogo && data.demographics?.totalPopulation
              ? (data.provincialTransactions[0].ntnCapoluogo / (data.demographics.totalPopulation / 1000))
              : undefined),
          // Provincial-level flag
          isProvincialTransaction: !data.historicalTransactions?.[0] && !!data.provincialTransactions?.[0],
          // Transaction period
          transactionPeriod: data.historicalTransactions?.[0]?.periodId
            ?? data.provincialTransactions?.[0]?.periodId,
        });
      } catch (e) {
        console.error("Failed to fetch municipality details:", e);
      }
    },
    [valuesByMunicipality, filters.propertySegment]
  );

  // Zone click handler - opens drawer for the zone's municipality
  const handleZoneClick = useCallback(
    async (municipalityId: string) => {
      // Set focused municipality for zone display
      setFocusedMunicipalityId(municipalityId);

      // Use the already-loaded value from the map layer
      const mapValue = valuesByMunicipality[municipalityId];

      // Set initial data with what we have
      setSelectedMunicipality({
        municipalityId,
        name: "Loading...",
        valueMidEurSqm: typeof mapValue === "number" ? mapValue : undefined,
      });
      setDrawerOpen(true);

      // Fetch full details from API
      try {
        const res = await fetch(
          `/api/municipality/${municipalityId}?segment=${filters.propertySegment}`
        );
        if (!res.ok) return;

        const data = await res.json();

        // Update with full data from API
        setSelectedMunicipality({
          municipalityId,
          name: data.municipality?.name || municipalityId,
          provinceCode: data.municipality?.provinceCode,
          provinceName: data.municipality?.provinceName,
          regionCode: data.municipality?.regionCode,
          regionName: data.municipality?.regionName,
          coastalFlag: data.municipality?.isCoastal,
          mountainFlag: data.municipality?.isMountain,
          valueMidEurSqm: data.historicalValues?.[0]?.valueMidEurSqm ?? mapValue,
          valueMinEurSqm: data.historicalValues?.[0]?.valueMinEurSqm,
          valueMaxEurSqm: data.historicalValues?.[0]?.valueMaxEurSqm,
          // Historical values for sparkline chart
          historicalValues: data.historicalValues?.map((v: { periodId: string; valueMidEurSqm: number | null; valueMinEurSqm?: number | null; valueMaxEurSqm?: number | null; zonesWithData: number | null }) => ({
            periodId: v.periodId,
            valueMidEurSqm: v.valueMidEurSqm,
            valueMinEurSqm: v.valueMinEurSqm,
            valueMaxEurSqm: v.valueMaxEurSqm,
            zonesWithData: v.zonesWithData,
          })),
          forecastAppreciationPct: data.forecast?.appreciationPct,
          forecastGrossYieldPct: data.forecast?.grossYieldPct,
          opportunityScore: data.forecast?.opportunityScore,
          confidenceScore: data.forecast?.confidenceScore,
          demographicsYear: data.demographics?.year,
          population: data.demographics?.totalPopulation,
          populationDensity: data.demographics?.populationDensity,
          youngRatio: data.demographics?.youngRatio,
          elderlyRatio: data.demographics?.elderlyRatio,
          foreignRatio: data.demographics?.foreignRatio,
          ntnTotal: data.historicalTransactions?.[0]?.ntnTotal
            ?? data.provincialTransactions?.[0]?.ntnTotal,
          ntnPer1000Pop: data.historicalTransactions?.[0]?.ntnPer1000Pop
            // Calculate from provincial data: use capoluogo NTN / population
            ?? (data.provincialTransactions?.[0]?.ntnCapoluogo && data.demographics?.totalPopulation
              ? (data.provincialTransactions[0].ntnCapoluogo / (data.demographics.totalPopulation / 1000))
              : undefined),
          isProvincialTransaction: !data.historicalTransactions?.[0] && !!data.provincialTransactions?.[0],
          transactionPeriod: data.historicalTransactions?.[0]?.periodId
            ?? data.provincialTransactions?.[0]?.periodId,
        });
      } catch (e) {
        console.error("Failed to fetch municipality details:", e);
      }
    },
    [valuesByMunicipality, filters.propertySegment]
  );

  // Metric-specific tooltip formatting
  const formatTooltipValue = useCallback((value: number, metric: MetricType): string => {
    switch (metric) {
      case "value_mid_eur_sqm":
        return `€${Math.round(value).toLocaleString()}/m²`;
      case "rent_mid_eur_sqm_month":
        return `€${value.toFixed(1)}/m²/mo`;
      case "gross_yield_pct":
        return `${value.toFixed(1)}% yield`;
      case "price_variance_pct":
        return `${value.toFixed(0)}% variance`;
      case "forecast_appreciation_pct":
        return `${value > 0 ? "+" : ""}${value.toFixed(1)}%`;
      case "forecast_gross_yield_pct":
        return `${value.toFixed(1)}% yield`;
      case "opportunity_score":
        return `${Math.round(value)} pts`;
      case "confidence_score":
        return `${Math.round(value)}% confidence`;
      case "foreign_ratio":
        return `${value.toFixed(1)}% foreign`;
      case "population_growth_rate":
        return `${value >= 0 ? "+" : ""}${value.toFixed(1)}% YoY`;
      case "value_pct_change":
        return `${value >= 0 ? "+" : ""}${value.toFixed(1)}% change`;
      default:
        return value.toLocaleString();
    }
  }, []);

  // Event handlers for each feature
  const onEachFeature = useCallback(
    (feature: Feature, layer: Layer) => {
      const name =
        feature?.properties?.name ??
        feature?.properties?.municipality_id ??
        "Unknown";
      const id = feature?.properties?.municipality_id as string | undefined;
      const v = id ? valuesByMunicipality[id] : null;

      let label: string;
      if (filters.showFlatTaxEligible) {
        const isEligible = isFlatTaxEligible(feature);
        label = `${name}${isEligible ? " ✓ 7% Flat Tax Eligible" : ""}`;
      } else {
        label =
          typeof v === "number"
            ? `${name}: ${formatTooltipValue(v, filters.metric)}`
            : `${name}: ${filters.metric === "value_pct_change" ? "Insufficient historical data" : "No data"}`;
      }

      layer.bindTooltip(label, {
        sticky: true,
        permanent: false,
        direction: "auto",
        className: "map-tooltip",
      });

      layer.on({
        click: () => handleFeatureClick(feature),
        mouseover: (e: LeafletMouseEvent) => {
          const target = e.target as Layer;
          // Close any previously active tooltip to prevent ghosts
          if (activeTooltipLayerRef.current && activeTooltipLayerRef.current !== target) {
            activeTooltipLayerRef.current.closeTooltip();
          }
          activeTooltipLayerRef.current = target;

          (target as L.Path).setStyle({
            weight: 2,
            color: "rgba(232, 196, 160, 0.8)",
            fillOpacity: 0.8,
          });
          (target as L.Path).bringToFront();
          target.openTooltip();
        },
        mouseout: (e: LeafletMouseEvent) => {
          const target = e.target as Layer;
          // Use styleRef to get current style (valueDomain may have changed since mount)
          const currentStyle = styleRef.current(feature);
          (target as L.Path).setStyle({
            weight: currentStyle.weight,
            color: currentStyle.color,
            fillColor: currentStyle.fillColor,
            fillOpacity: currentStyle.fillOpacity,
          });
          target.closeTooltip();
          // Clear active ref if this was the active layer
          if (activeTooltipLayerRef.current === target) {
            activeTooltipLayerRef.current = null;
          }
        },
      });
    },
    [valuesByMunicipality, handleFeatureClick, filters.showFlatTaxEligible, filters.metric, isFlatTaxEligible, formatTooltipValue]
  );

  return (
    <div className="map-container">
      {/* Filters Sidebar */}
      <FiltersSidebar
        filters={filters}
        onFiltersChange={setFilters}
        regions={regions}
        provinces={provinces}
        isCollapsed={sidebarCollapsed}
        onToggleCollapse={() => setSidebarCollapsed(!sidebarCollapsed)}
        showHiddenMetrics={showHiddenMetrics}
        availablePeriodsCount={availablePeriodsCount}
        latestPeriod={latestPeriod}
      />

      {/* Map */}
      <MapContainer
        center={[41.8719, 12.5674]}
        zoom={6}
        scrollWheelZoom
        className="map-leaflet"
        zoomControl={false}
      >
        <ZoomControl position="bottomright" />
        <TileLayer attribution={DARK_ATTRIBUTION} url={DARK_TILES} />
        {geojson && (
          <GeoJSON
            key={`${filters.metric}-${filters.propertySegment}-${filters.showFlatTaxEligible}-${filters.region || 'all'}-${filters.province || 'all'}-${filters.semestersToAverage}-${filters.valueChangePeriod ?? 'default'}-${Object.keys(valuesByMunicipality).length}-${Object.keys(flatTaxEligibility).length}`}
            data={geojson}
            style={style}
            onEachFeature={onEachFeature}
          />
        )}
        {/* Region boundaries for visual clarity */}
        <RegionBoundaries />
        {/* ZoneLayer handles metric filtering internally for municipality-only metrics */}
        <ZoneLayer
          municipalityId={effectiveMunicipalityId}
          visible={currentZoom >= 11}
          metric={filters.metric}
          valueChangePeriod={filters.valueChangePeriod}
          onZoneClick={handleZoneClick}
          globalValueDomain={valueDomain}
        />
        {/* Labels layer on top of polygons for readability */}
        <TileLayer url={DARK_LABELS} pane="shadowPane" />
        <MapController onZoomChange={handleZoomChange} onCenterChange={handleCenterChange} onBoundsChange={handleBoundsChange} />
        <MapRefCapture mapRef={mapRef} activeTooltipLayerRef={activeTooltipLayerRef} />
        <FocusHandler
          municipalityId={focusParam}
          geojson={geojson as FeatureCollection | null}
          onFocused={setFocusedMunicipalityId}
          shouldFocus={shouldFocus}
          onFocusComplete={setLastFocusedParam}
        />
        {/* User location marker - rendered last and in markerPane for highest z-index */}
        {userLocation && (
          <CircleMarker
            center={userLocation}
            radius={10}
            pane="markerPane"
            pathOptions={{
              color: '#facc15',
              fillColor: '#fde047',
              fillOpacity: 0.5,
              weight: 3,
            }}
          />
        )}
      </MapContainer>

      {/* Legend */}
      <MapLegend
        metric={filters.metric}
        min={valueDomain.min}
        max={valueDomain.max}
        isLoading={loading}
        showFlatTaxEligible={filters.showFlatTaxEligible}
      />

      {/* Loading overlay */}
      {loading && (
        <div className="loading-overlay">
          <div className="loading-overlay__content">
            <div className="loading-overlay__spinner" />
            <div className="loading-overlay__progress">
              <div className="loading-overlay__progress-bar">
                <div
                  className="loading-overlay__progress-fill"
                  style={{ width: `${loadingProgress.percent}%` }}
                />
              </div>
              <span className="loading-overlay__percent">{loadingProgress.percent}%</span>
            </div>
            <span className="loading-overlay__text">{loadingProgress.stage}</span>
          </div>
        </div>
      )}

      {/* Map toolbar */}
      <div className="map-toolbar">
        <button
          className="toolbar-button"
          onClick={() => setCommandPaletteOpen(true)}
          aria-label="Search locations"
        >
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
            <circle cx="11" cy="11" r="8" />
            <path d="m21 21-4.35-4.35" />
          </svg>
          <span className="toolbar-button__text">Search</span>
          <kbd className="toolbar-button__kbd">⌘K</kbd>
        </button>
        <div className="toolbar-divider" />
        <button
          className="toolbar-button toolbar-button--icon"
          onClick={() => {
            if (mapRef.current) {
              mapRef.current.flyTo([41.8719, 12.5674], 6, { duration: 0.8 });
              setFocusedMunicipalityId(null);
            }
          }}
          aria-label="Zoom out to full map"
          title="Zoom out to full map"
        >
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
            <path d="M15 3h6v6M9 21H3v-6M21 3l-7 7M3 21l7-7" />
          </svg>
        </button>
      </div>

      {/* Zone indicator - hide for municipality-only metrics that don't have zone data */}
      {effectiveMunicipalityId && currentZoom >= 11 && ![
        "foreign_ratio",
        "population_growth_rate",
        "vehicle_arson_rate",
        "forecast_appreciation_pct",
        "forecast_gross_yield_pct",
        "opportunity_score",
        "confidence_score",
      ].includes(filters.metric) && (
        <div className="zone-indicator">
          <span className="zone-indicator__icon">◎</span>
          <span className="zone-indicator__text">
            Zones: {selectedMunicipality?.name || effectiveMunicipalityId}
          </span>
          {focusedMunicipalityId && (
            <button
              className="zone-indicator__close"
              onClick={() => setFocusedMunicipalityId(null)}
              aria-label="Clear zone focus"
            >
              ×
            </button>
          )}
        </div>
      )}

      {/* Municipality Drawer */}
      <MunicipalityDrawer
        municipality={selectedMunicipality}
        isOpen={drawerOpen}
        onClose={() => setDrawerOpen(false)}
        onAddToCompare={handleAddToCompare}
        isInCompareList={selectedMunicipality ? isInCompareList(selectedMunicipality.municipalityId) : false}
      />

      {/* Compare Bar */}
      <CompareBar
        municipalities={compareList}
        onRemove={handleRemoveFromCompare}
        onClear={handleClearCompare}
      />

      {/* Command Palette */}
      <CommandPalette
        isOpen={commandPaletteOpen}
        onClose={() => setCommandPaletteOpen(false)}
        onSelectLocation={handleZoomToBounds}
        onFlyToCoords={handleFlyToCoords}
        onUserLocation={handleUserLocation}
      />

      <style jsx global>{`
        .map-container {
          position: absolute;
          inset: 0;
          width: 100%;
          height: 100%;
          background: #0d0f12;
        }

        .map-leaflet {
          width: 100%;
          height: 100%;
          background: #0d0f12;
        }

        .map-tooltip {
          background: linear-gradient(165deg,
            rgba(22, 25, 32, 0.95) 0%,
            rgba(13, 15, 18, 0.97) 100%
          );
          border: 1px solid rgba(255, 255, 255, 0.1);
          border-radius: 8px;
          padding: 8px 12px;
          font-family: 'DM Sans', -apple-system, sans-serif;
          font-size: 0.8rem;
          color: #f0f2f5;
          box-shadow: 0 4px 12px rgba(0, 0, 0, 0.3);
        }

        .map-tooltip::before {
          display: none;
        }

        .leaflet-control-zoom {
          border: none !important;
          box-shadow: 0 4px 12px rgba(0, 0, 0, 0.3) !important;
        }

        .leaflet-control-zoom a {
          background: linear-gradient(165deg,
            rgba(22, 25, 32, 0.95) 0%,
            rgba(13, 15, 18, 0.97) 100%
          ) !important;
          border: 1px solid rgba(255, 255, 255, 0.08) !important;
          color: #a8b3c7 !important;
          width: 36px !important;
          height: 36px !important;
          line-height: 36px !important;
          font-size: 18px !important;
        }

        .leaflet-control-zoom a:hover {
          background: rgba(255, 255, 255, 0.08) !important;
          color: #f0f2f5 !important;
        }

        .leaflet-control-zoom-in {
          border-radius: 8px 8px 0 0 !important;
        }

        .leaflet-control-zoom-out {
          border-radius: 0 0 8px 8px !important;
        }

        .loading-overlay {
          position: absolute;
          inset: 0;
          z-index: 1000;
          display: flex;
          align-items: center;
          justify-content: center;
          background: rgba(13, 15, 18, 0.7);
          backdrop-filter: blur(4px);
        }

        .loading-overlay__content {
          display: flex;
          flex-direction: column;
          align-items: center;
          gap: 16px;
          padding: 32px 48px;
          background: linear-gradient(165deg,
            rgba(22, 25, 32, 0.98) 0%,
            rgba(13, 15, 18, 0.99) 100%
          );
          border: 1px solid rgba(255, 255, 255, 0.1);
          border-radius: 16px;
          box-shadow: 0 8px 32px rgba(0, 0, 0, 0.4);
        }

        .loading-overlay__spinner {
          width: 40px;
          height: 40px;
          border: 3px solid rgba(196, 120, 92, 0.2);
          border-top-color: #c4785c;
          border-radius: 50%;
          animation: spin 1s linear infinite;
        }

        @keyframes spin {
          to {
            transform: rotate(360deg);
          }
        }

        .loading-overlay__progress {
          display: flex;
          align-items: center;
          gap: 12px;
          width: 200px;
        }

        .loading-overlay__progress-bar {
          flex: 1;
          height: 6px;
          background: rgba(255, 255, 255, 0.1);
          border-radius: 3px;
          overflow: hidden;
        }

        .loading-overlay__progress-fill {
          height: 100%;
          background: linear-gradient(90deg, #c4785c, #e8a87c);
          border-radius: 3px;
          transition: width 0.3s ease-out;
        }

        .loading-overlay__percent {
          font-family: 'DM Sans', -apple-system, sans-serif;
          font-size: 0.8rem;
          font-weight: 600;
          color: #c4785c;
          min-width: 36px;
          text-align: right;
          font-variant-numeric: tabular-nums;
        }

        .loading-overlay__text {
          font-family: 'DM Sans', -apple-system, sans-serif;
          font-size: 0.85rem;
          font-weight: 500;
          color: #6b7a90;
          letter-spacing: 0.02em;
        }

        .map-toolbar {
          position: absolute;
          top: 16px;
          left: 50%;
          transform: translateX(-50%);
          z-index: 1000;
          display: flex;
          align-items: center;
          gap: 0;
          background: linear-gradient(165deg,
            rgba(22, 25, 32, 0.95) 0%,
            rgba(13, 15, 18, 0.97) 100%
          );
          backdrop-filter: blur(12px);
          border: 1px solid rgba(255, 255, 255, 0.08);
          border-radius: 24px;
          box-shadow: 0 4px 12px rgba(0, 0, 0, 0.2);
        }

        .toolbar-button {
          display: flex;
          align-items: center;
          gap: 8px;
          padding: 10px 16px;
          background: transparent;
          border: none;
          font-family: 'DM Sans', -apple-system, sans-serif;
          font-size: 0.85rem;
          color: #6b7a90;
          cursor: pointer;
          transition: all 0.15s ease;
        }

        .toolbar-button:first-child {
          border-radius: 24px 0 0 24px;
        }

        .toolbar-button:last-child {
          border-radius: 0 24px 24px 0;
        }

        .toolbar-button:hover {
          color: #a8b3c7;
          background: rgba(255, 255, 255, 0.04);
        }

        .toolbar-button--icon {
          padding: 10px 14px;
        }

        .toolbar-button__text {
          font-weight: 500;
        }

        .toolbar-button__kbd {
          padding: 3px 6px;
          background: rgba(255, 255, 255, 0.06);
          border: 1px solid rgba(255, 255, 255, 0.1);
          border-radius: 4px;
          font-size: 0.7rem;
          font-family: -apple-system, BlinkMacSystemFont, sans-serif;
          color: #4a5568;
        }

        .toolbar-divider {
          width: 1px;
          height: 20px;
          background: rgba(255, 255, 255, 0.1);
        }

        .zone-indicator {
          position: absolute;
          top: 56px;
          right: 16px;
          z-index: 1000;
          display: flex;
          align-items: center;
          gap: 8px;
          padding: 8px 12px;
          background: linear-gradient(165deg,
            rgba(196, 120, 92, 0.15) 0%,
            rgba(196, 120, 92, 0.08) 100%
          );
          backdrop-filter: blur(12px);
          border: 1px solid rgba(196, 120, 92, 0.3);
          border-radius: 20px;
          font-size: 0.7rem;
          color: #f0f2f5;
          box-shadow: 0 4px 12px rgba(0, 0, 0, 0.2);
          animation: slideIn 0.3s ease;
        }

        @keyframes slideIn {
          from {
            opacity: 0;
            transform: translateX(10px);
          }
          to {
            opacity: 1;
            transform: translateX(0);
          }
        }

        .zone-indicator__icon {
          color: #c4785c;
          font-size: 0.9rem;
        }

        .zone-indicator__text {
          font-weight: 500;
          letter-spacing: 0.02em;
          max-width: 150px;
          overflow: hidden;
          text-overflow: ellipsis;
          white-space: nowrap;
        }

        .zone-indicator__close {
          background: none;
          border: none;
          color: #6b7a90;
          font-size: 1rem;
          cursor: pointer;
          padding: 0 0 0 4px;
          line-height: 1;
          transition: color 0.2s;
        }

        .zone-indicator__close:hover {
          color: #f0f2f5;
        }

        /* User location marker pulse animation */
        .leaflet-interactive[stroke="#facc15"] {
          animation: locationPulse 2s ease-in-out infinite;
        }

        @keyframes locationPulse {
          0%, 100% {
            stroke-opacity: 1;
            fill-opacity: 0.5;
          }
          50% {
            stroke-opacity: 0.7;
            fill-opacity: 0.25;
          }
        }
      `}</style>
    </div>
  );
}
