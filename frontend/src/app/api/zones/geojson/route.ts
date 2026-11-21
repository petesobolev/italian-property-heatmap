import { NextResponse } from "next/server";
import { createSupabaseServerClient } from "@/lib/supabase/server";
import { promises as fs } from "fs";
import path from "path";

// Cache zone geometries in memory (they rarely change)
// Key: municipality_id, Value: { data: geojson, timestamp: Date }
const zoneGeometryCache = new Map<string, { data: unknown; timestamp: number }>();
const CACHE_TTL_MS = 60 * 60 * 1000; // 1 hour cache TTL

interface ZoneRow {
  omi_zone_id: string;
  zone_code: string;
  zone_description: string | null;
  zone_type: string | null;
}

interface ZoneValueRow {
  omi_zone_id: string;
  period_id: string;
  value_mid_eur_sqm: number | null;
  value_min_eur_sqm: number | null;
  value_max_eur_sqm: number | null;
  rent_mid_eur_sqm_month: number | null;
  rent_min_eur_sqm_month: number | null;
  rent_max_eur_sqm_month: number | null;
  value_pct_change_1s: number | null;
}

// Get zone value change using pre-calculated columns or fallback to municipality level
async function getZoneValueChange(
  supabase: ReturnType<typeof createSupabaseServerClient>,
  zoneIds: string[],
  municipalityId: string,
  segment: string,
  changeYears: number,
  currentPeriodId?: string
): Promise<{ valuesByZoneCode: Map<string, number | null>; source: string }> {
  // First, try to get pre-calculated zone-level change from the latest period
  // The aggregation SQL pre-computes value_pct_change_1s (6mo) and value_pct_change_2s (1yr)
  if (changeYears === 1) {
    // Build query - use current period if known for efficiency
    let query = supabase
      .schema("mart")
      .from("omi_zone_values_semester")
      .select("omi_zone_id, value_pct_change_2s")
      .in("omi_zone_id", zoneIds)
      .eq("property_segment", segment);

    if (currentPeriodId) {
      query = query.eq("period_id", currentPeriodId);
    } else {
      query = query.order("period_id", { ascending: false });
    }

    const { data: zoneData } = await query;

    if (zoneData && zoneData.length > 0) {
      // Get the most recent value for each zone
      const valuesByZoneCode = new Map<string, number | null>();
      for (const row of zoneData) {
        const zoneCode = row.omi_zone_id.split("_").slice(1).join("_");
        if (!valuesByZoneCode.has(zoneCode) && row.value_pct_change_2s !== null) {
          valuesByZoneCode.set(zoneCode, row.value_pct_change_2s);
        }
      }
      if (valuesByZoneCode.size > 0) {
        return { valuesByZoneCode, source: "zone_precalculated" };
      }
    }
  }

  // Fallback: Get municipality-level value change and apply to all zones
  // This provides meaningful data even when zone-level historical data isn't available
  // Use zone-filtered data to ensure consistent comparison
  const { data: historicalData } = await supabase
    .schema("mart")
    .from("municipality_values_semester")
    .select("period_id, value_mid_eur_sqm, zones_with_data")
    .eq("municipality_id", municipalityId)
    .eq("property_segment", segment)
    .not("value_mid_eur_sqm", "is", null)
    .order("period_id", { ascending: false });

  if (!historicalData || historicalData.length < 2) {
    return { valuesByZoneCode: new Map(), source: "no_historical_data" };
  }

  // Get recent periods (last 8 semesters) to calculate expected zone count
  const recentValues = historicalData.slice(0, 8);
  const zoneCounts = recentValues.map(v => v.zones_with_data ?? 0).filter(z => z > 0);

  // Find mode (most common) zone count
  const zoneFreq = new Map<number, number>();
  for (const count of zoneCounts) {
    zoneFreq.set(count, (zoneFreq.get(count) ?? 0) + 1);
  }
  let expectedZones = 0;
  let maxFreq = 0;
  for (const [count, freq] of zoneFreq) {
    if (freq > maxFreq || (freq === maxFreq && count > expectedZones)) {
      expectedZones = count;
      maxFreq = freq;
    }
  }

  // Filter to periods with consistent zone coverage (within 90% of expected)
  const zoneThreshold = Math.floor(expectedZones * 0.9);
  const completeValues = historicalData.filter(
    v => expectedZones <= 1 || (v.zones_with_data ?? 0) >= zoneThreshold
  );

  if (completeValues.length < 2) {
    return { valuesByZoneCode: new Map(), source: "insufficient_complete_data" };
  }

  // Determine how many semesters to look back
  const semestersBack = changeYears === 0
    ? completeValues.length - 1
    : changeYears * 2;

  const currentValue = completeValues[0];
  const comparisonIndex = Math.min(semestersBack, completeValues.length - 1);
  const comparisonValue = completeValues[comparisonIndex];

  if (!currentValue?.value_mid_eur_sqm || !comparisonValue?.value_mid_eur_sqm || comparisonValue.value_mid_eur_sqm <= 0) {
    return { valuesByZoneCode: new Map(), source: "municipality_no_data" };
  }

  const municipalityChange = ((currentValue.value_mid_eur_sqm - comparisonValue.value_mid_eur_sqm) / comparisonValue.value_mid_eur_sqm) * 100;

  // Apply municipality-level change to all zones (same value for all)
  const valuesByZoneCode = new Map<string, number | null>();
  for (const zoneId of zoneIds) {
    const zoneCode = zoneId.split("_").slice(1).join("_");
    valuesByZoneCode.set(zoneCode, municipalityChange);
  }

  return { valuesByZoneCode, source: "municipality_fallback" };
}

// Calculate metric value from zone data
function calculateZoneMetricValue(
  row: ZoneValueRow,
  metric: string
): number | null {
  switch (metric) {
    case "value_mid_eur_sqm":
      return row.value_mid_eur_sqm;
    case "rent_mid_eur_sqm_month":
      return row.rent_mid_eur_sqm_month;
    case "gross_yield_pct":
      if (row.rent_mid_eur_sqm_month && row.value_mid_eur_sqm && row.value_mid_eur_sqm > 0) {
        return (row.rent_mid_eur_sqm_month * 12 / row.value_mid_eur_sqm) * 100;
      }
      return null;
    case "price_variance_pct":
      if (row.value_min_eur_sqm && row.value_max_eur_sqm && row.value_mid_eur_sqm && row.value_mid_eur_sqm > 0) {
        return ((row.value_max_eur_sqm - row.value_min_eur_sqm) / row.value_mid_eur_sqm) * 100;
      }
      return null;
    default:
      return row.value_mid_eur_sqm;
  }
}

interface MunicipalityGeom {
  municipality_id: string;
  geom: GeoJSON.Geometry | null;
  geom_simplified: GeoJSON.Geometry | null;
}

interface DemoMunicipalityFeature {
  type: "Feature";
  properties: {
    municipality_id: string;
    name: string;
  };
  geometry: GeoJSON.Geometry;
}

// Demo zone definitions for major cities
const DEMO_ZONES: Record<string, Array<{ code: string; type: string; name: string; value: number }>> = {
  "015146": [ // Milano
    { code: "B1", type: "B", name: "Centro Storico", value: 8500 },
    { code: "B2", type: "B", name: "Duomo - San Babila", value: 9200 },
    { code: "C1", type: "C", name: "Porta Venezia", value: 6200 },
    { code: "C2", type: "C", name: "Navigli", value: 6800 },
    { code: "C3", type: "C", name: "Isola", value: 5900 },
    { code: "D1", type: "D", name: "Città Studi", value: 4200 },
    { code: "D2", type: "D", name: "Lambrate", value: 4500 },
    { code: "D3", type: "D", name: "Lorenteggio", value: 3500 },
    { code: "E1", type: "E", name: "Quarto Oggiaro", value: 2800 },
    { code: "E2", type: "E", name: "Baggio", value: 2600 },
    { code: "R1", type: "R", name: "Chiaravalle", value: 2200 },
  ],
  "058091": [ // Roma
    { code: "B1", type: "B", name: "Centro Storico", value: 7200 },
    { code: "B2", type: "B", name: "Trastevere", value: 6800 },
    { code: "B3", type: "B", name: "Prati", value: 6500 },
    { code: "C1", type: "C", name: "Testaccio", value: 5200 },
    { code: "C2", type: "C", name: "San Giovanni", value: 4800 },
    { code: "C3", type: "C", name: "Trieste", value: 5500 },
    { code: "C4", type: "C", name: "Parioli", value: 6200 },
    { code: "D1", type: "D", name: "Tuscolano", value: 3500 },
    { code: "D2", type: "D", name: "Montesacro", value: 3200 },
    { code: "D3", type: "D", name: "Ostiense", value: 3400 },
    { code: "D4", type: "D", name: "Magliana", value: 2900 },
    { code: "E1", type: "E", name: "Tor Bella Monaca", value: 2200 },
    { code: "E2", type: "E", name: "Casal Palocco", value: 2800 },
    { code: "R1", type: "R", name: "Campagna Romana", value: 1800 },
  ],
  "048017": [ // Firenze
    { code: "B1", type: "B", name: "Centro Storico", value: 6500 },
    { code: "B2", type: "B", name: "Santa Croce", value: 5800 },
    { code: "C1", type: "C", name: "San Frediano", value: 4500 },
    { code: "C2", type: "C", name: "Campo di Marte", value: 4200 },
    { code: "D1", type: "D", name: "Rifredi", value: 3200 },
    { code: "D2", type: "D", name: "Isolotto", value: 2900 },
    { code: "E1", type: "E", name: "Peretola", value: 2400 },
  ],
  "027042": [ // Venezia
    { code: "B1", type: "B", name: "San Marco", value: 7500 },
    { code: "B2", type: "B", name: "Dorsoduro", value: 6200 },
    { code: "C1", type: "C", name: "Cannaregio", value: 4800 },
    { code: "C2", type: "C", name: "Giudecca", value: 4200 },
    { code: "D1", type: "D", name: "Mestre Centro", value: 2800 },
    { code: "D2", type: "D", name: "Marghera", value: 2200 },
    { code: "E1", type: "E", name: "Favaro Veneto", value: 1900 },
  ],
  "063049": [ // Napoli
    { code: "B1", type: "B", name: "Chiaia", value: 5500 },
    { code: "B2", type: "B", name: "Centro Storico", value: 4200 },
    { code: "C1", type: "C", name: "Vomero", value: 4800 },
    { code: "C2", type: "C", name: "Posillipo", value: 5200 },
    { code: "D1", type: "D", name: "Fuorigrotta", value: 2800 },
    { code: "D2", type: "D", name: "Bagnoli", value: 2400 },
    { code: "E1", type: "E", name: "Scampia", value: 1400 },
    { code: "E2", type: "E", name: "Ponticelli", value: 1600 },
  ],
};

// Generate demo zone geometries by creating a grid within the municipality bounds
function generateDemoZoneGeometries(
  zones: Array<{ code: string; type: string; name: string; value: number }>,
  municipalityGeom: GeoJSON.Geometry | null
): Array<{ zone: typeof zones[0]; geometry: GeoJSON.Polygon }> {
  const results: Array<{ zone: typeof zones[0]; geometry: GeoJSON.Polygon }> = [];

  if (!municipalityGeom) {
    return results;
  }

  // Get bounding box of the municipality
  const bbox = getBoundingBox(municipalityGeom);
  if (!bbox) return results;

  const [minLng, minLat, maxLng, maxLat] = bbox;
  const width = maxLng - minLng;
  const height = maxLat - minLat;

  // Calculate center for concentric zone layout
  const centerLng = (minLng + maxLng) / 2;
  const centerLat = (minLat + maxLat) / 2;

  // Sort zones by type (B=center, C=semi-center, D=peripheral, E=suburban, R=rural)
  const zoneOrder: Record<string, number> = { B: 0, C: 1, D: 2, E: 3, R: 4 };
  const sortedZones = [...zones].sort((a, b) => {
    return (zoneOrder[a.type] ?? 5) - (zoneOrder[b.type] ?? 5);
  });

  // Group zones by type
  const zonesByType = new Map<string, typeof zones>();
  for (const zone of sortedZones) {
    if (!zonesByType.has(zone.type)) {
      zonesByType.set(zone.type, []);
    }
    zonesByType.get(zone.type)!.push(zone);
  }

  // Generate geometries based on zone type
  const typeRadii: Record<string, [number, number]> = {
    B: [0, 0.2],
    C: [0.2, 0.45],
    D: [0.45, 0.7],
    E: [0.7, 0.9],
    R: [0.9, 1.1],
  };

  for (const [type, typeZones] of zonesByType) {
    const [innerR, outerR] = typeRadii[type] || [0.8, 1.0];
    const count = typeZones.length;

    for (let i = 0; i < count; i++) {
      const zone = typeZones[i];

      // Calculate angle segment for this zone
      const startAngle = (i / count) * 2 * Math.PI;
      const endAngle = ((i + 1) / count) * 2 * Math.PI;

      // Create a wedge-shaped polygon
      const innerRadius = Math.max(width, height) * 0.5 * innerR;
      const outerRadius = Math.max(width, height) * 0.5 * outerR;

      const points: [number, number][] = [];
      const steps = 12;

      // Inner arc
      for (let s = 0; s <= steps; s++) {
        const angle = startAngle + (s / steps) * (endAngle - startAngle);
        points.push([
          centerLng + innerRadius * Math.cos(angle) * (width / Math.max(height, 0.001)),
          centerLat + innerRadius * Math.sin(angle),
        ]);
      }

      // Outer arc (reverse direction)
      for (let s = steps; s >= 0; s--) {
        const angle = startAngle + (s / steps) * (endAngle - startAngle);
        points.push([
          centerLng + outerRadius * Math.cos(angle) * (width / Math.max(height, 0.001)),
          centerLat + outerRadius * Math.sin(angle),
        ]);
      }

      // Close the polygon
      points.push(points[0]);

      results.push({
        zone,
        geometry: {
          type: "Polygon",
          coordinates: [points],
        },
      });
    }
  }

  return results;
}

function getBoundingBox(geom: GeoJSON.Geometry): [number, number, number, number] | null {
  const coords: number[][] = [];

  function extractCoords(g: GeoJSON.Geometry) {
    if (g.type === "Point") {
      coords.push(g.coordinates as number[]);
    } else if (g.type === "MultiPoint" || g.type === "LineString") {
      coords.push(...(g.coordinates as number[][]));
    } else if (g.type === "MultiLineString" || g.type === "Polygon") {
      for (const ring of g.coordinates as number[][][]) {
        coords.push(...ring);
      }
    } else if (g.type === "MultiPolygon") {
      for (const polygon of g.coordinates as number[][][][]) {
        for (const ring of polygon) {
          coords.push(...ring);
        }
      }
    } else if (g.type === "GeometryCollection") {
      for (const geom of g.geometries) {
        extractCoords(geom);
      }
    }
  }

  extractCoords(geom);

  if (coords.length === 0) return null;

  let minLng = Infinity, minLat = Infinity;
  let maxLng = -Infinity, maxLat = -Infinity;

  for (const [lng, lat] of coords) {
    minLng = Math.min(minLng, lng);
    minLat = Math.min(minLat, lat);
    maxLng = Math.max(maxLng, lng);
    maxLat = Math.max(maxLat, lat);
  }

  return [minLng, minLat, maxLng, maxLat];
}

async function loadDemoMunicipality(municipalityId: string): Promise<GeoJSON.Geometry | null> {
  try {
    const filePath = path.join(process.cwd(), "public", "demo", "municipalities.geojson");
    const fileContent = await fs.readFile(filePath, "utf-8");
    const data = JSON.parse(fileContent) as { features: DemoMunicipalityFeature[] };

    const feature = data.features.find(
      (f) => f.properties.municipality_id === municipalityId
    );

    return feature?.geometry || null;
  } catch {
    return null;
  }
}

export async function GET(request: Request) {
  const { searchParams } = new URL(request.url);
  const municipalityId = searchParams.get("municipality_id");
  const segment = searchParams.get("segment") ?? "residential";
  const metric = searchParams.get("metric") ?? "value_mid_eur_sqm";
  const changeYears = Number(searchParams.get("changeYears") ?? "1");

  if (!municipalityId) {
    return NextResponse.json(
      { error: "municipality_id is required" },
      { status: 400 }
    );
  }

  const supabase = createSupabaseServerClient();

  // First, try to get zones with real geometry from database
  // Use cache to avoid expensive ST_SimplifyPreserveTopology calls on every request
  const cacheKey = municipalityId;
  const cached = zoneGeometryCache.get(cacheKey);
  const now = Date.now();

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  let geojsonData: any;

  if (cached && (now - cached.timestamp) < CACHE_TTL_MS) {
    // Deep clone to avoid mutation issues
    geojsonData = JSON.parse(JSON.stringify(cached.data)) as typeof geojsonData;
  } else {
    const { data: fetchedData } = await supabase.rpc(
      "get_omi_zones_geojson",
      { p_municipality_id: municipalityId }
    );
    geojsonData = fetchedData;

    // Cache the raw geometry data (before adding values)
    if (geojsonData?.features?.length > 0) {
      zoneGeometryCache.set(cacheKey, {
        data: JSON.parse(JSON.stringify(geojsonData)),
        timestamp: now,
      });
    }
  }

  if (geojsonData?.features?.length > 0 &&
      geojsonData.features.some((f: { geometry: unknown }) => f.geometry !== null)) {
    // Real geometry exists in database
    // Zone IDs might use cadastral codes (H501_B1) or ISTAT codes (058091_B1)
    // We need to try both formats when looking up values
    const zoneIds = geojsonData.features.map(
      (f: { properties: { omi_zone_id: string } }) => f.properties.omi_zone_id
    );

    // Also build ISTAT-formatted IDs (municipalityId is already ISTAT format)
    const istatZoneIds = geojsonData.features.map(
      (f: { properties: { omi_zone_id: string } }) => {
        const zoneCode = f.properties.omi_zone_id.split("_").slice(1).join("_");
        return `${municipalityId}_${zoneCode}`;
      }
    );

    // Query values using both ID formats - fetch all columns needed for metric calculations
    const allZoneIds = [...new Set([...zoneIds, ...istatZoneIds])];

    // Get the current period ID to fetch only latest data (avoid loading all historical data)
    const { data: latestPeriod } = await supabase
      .schema("mart")
      .from("omi_zone_values_semester")
      .select("period_id")
      .in("omi_zone_id", allZoneIds.slice(0, 5)) // Sample a few zone IDs
      .eq("property_segment", segment)
      .order("period_id", { ascending: false })
      .limit(1)
      .single();

    const currentPeriodId = latestPeriod?.period_id;

    // Handle value_pct_change metric separately - needs historical comparison
    if (metric === "value_pct_change") {
      const { valuesByZoneCode, source: valueSource } = await getZoneValueChange(
        supabase, allZoneIds, municipalityId, segment, changeYears, currentPeriodId
      );

      for (const feature of geojsonData.features) {
        const zoneCode = feature.properties.omi_zone_id.split("_").slice(1).join("_");
        feature.properties.metric_value = valuesByZoneCode.get(zoneCode) ?? null;
        feature.properties.value_mid_eur_sqm = null; // Not applicable for this metric
      }

      // Sort by area for proper z-ordering
      const getArea = (geom: GeoJSON.Geometry | null): number => {
        if (!geom) return 0;
        const bbox = getBoundingBox(geom);
        if (!bbox) return 0;
        return (bbox[2] - bbox[0]) * (bbox[3] - bbox[1]);
      };

      geojsonData.features.sort((a: { geometry: GeoJSON.Geometry | null }, b: { geometry: GeoJSON.Geometry | null }) => {
        return getArea(b.geometry) - getArea(a.geometry);
      });

      return NextResponse.json({
        ...geojsonData,
        municipality_id: municipalityId,
        segment,
        metric,
        changeYears,
        source: "database",
        valueSource, // Indicates whether data is zone-level or municipality fallback
      }, {
        headers: {
          "Cache-Control": "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400",
        },
      });
    }

    // Fetch zone values - use current period if available for efficiency
    let valuesQuery = supabase
      .schema("mart")
      .from("omi_zone_values_semester")
      .select("omi_zone_id, value_mid_eur_sqm, value_min_eur_sqm, value_max_eur_sqm, rent_mid_eur_sqm_month")
      .in("omi_zone_id", allZoneIds)
      .eq("property_segment", segment);

    // Filter to current period if known (much faster than fetching all history)
    if (currentPeriodId) {
      valuesQuery = valuesQuery.eq("period_id", currentPeriodId);
    } else {
      valuesQuery = valuesQuery.order("period_id", { ascending: false });
    }

    const { data: values } = await valuesQuery;

    // Build a map from zone_code to metric value (to handle both ID formats)
    const valuesByZoneCode = new Map<string, number | null>();
    for (const v of (values as ZoneValueRow[]) ?? []) {
      const zoneCode = v.omi_zone_id.split("_").slice(1).join("_");
      if (!valuesByZoneCode.has(zoneCode)) {
        valuesByZoneCode.set(zoneCode, calculateZoneMetricValue(v, metric));
      }
    }

    for (const feature of geojsonData.features) {
      const zoneCode = feature.properties.omi_zone_id.split("_").slice(1).join("_");
      feature.properties.metric_value = valuesByZoneCode.get(zoneCode) ?? null;
      // Keep value_mid_eur_sqm for backwards compatibility
      feature.properties.value_mid_eur_sqm = valuesByZoneCode.get(zoneCode) ?? null;
    }

    // Sort features by bounding box area (descending) so smaller zones render on top
    // This ensures that regardless of zone type, smaller zones capture mouse events
    const getArea = (geom: GeoJSON.Geometry | null): number => {
      if (!geom) return 0;
      const bbox = getBoundingBox(geom);
      if (!bbox) return 0;
      return (bbox[2] - bbox[0]) * (bbox[3] - bbox[1]); // width * height
    };

    geojsonData.features.sort((a: { geometry: GeoJSON.Geometry | null }, b: { geometry: GeoJSON.Geometry | null }) => {
      const areaA = getArea(a.geometry);
      const areaB = getArea(b.geometry);
      return areaB - areaA; // Larger areas first (bottom), smaller areas last (top)
    });

    return NextResponse.json({
      ...geojsonData,
      municipality_id: municipalityId,
      segment,
      metric,
      source: "database",
    }, {
      headers: {
        // Cache for 5 minutes on client, 1 hour on CDN
        "Cache-Control": "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400",
      },
    });
  }

  // No real geometry, try to get zones from database without geometry
  const { data: zonesData } = await supabase
    .schema("core")
    .from("omi_zones")
    .select("omi_zone_id, zone_code, zone_description, zone_type")
    .eq("municipality_id", municipalityId);

  let zones = (zonesData as ZoneRow[]) ?? [];

  // If no zones in database, check if we have demo zones
  const demoZones = DEMO_ZONES[municipalityId];

  if (zones.length === 0 && !demoZones) {
    return NextResponse.json({
      type: "FeatureCollection",
      features: [],
      municipality_id: municipalityId,
      segment,
      source: "no_zones",
    });
  }

  // Get municipality geometry - first try database, then demo file
  let municipalityGeom: GeoJSON.Geometry | null = null;

  const { data: munGeom } = await supabase
    .schema("core")
    .from("municipalities")
    .select("municipality_id, geom, geom_simplified")
    .eq("municipality_id", municipalityId)
    .single();

  municipalityGeom = (munGeom as MunicipalityGeom | null)?.geom_simplified ||
                     (munGeom as MunicipalityGeom | null)?.geom ||
                     null;

  // If no geometry in database, try demo file
  if (!municipalityGeom) {
    municipalityGeom = await loadDemoMunicipality(municipalityId);
  }

  if (!municipalityGeom) {
    return NextResponse.json({
      type: "FeatureCollection",
      features: [],
      municipality_id: municipalityId,
      segment,
      source: "no_geometry",
    });
  }

  // Use demo zones if database zones are empty
  if (demoZones && zones.length === 0) {
    // Generate features from demo zones
    const zoneGeometries = generateDemoZoneGeometries(demoZones, municipalityGeom);

    const features = zoneGeometries.map(({ zone, geometry }) => ({
      type: "Feature" as const,
      properties: {
        omi_zone_id: `${municipalityId}_${zone.code}`,
        zone_code: zone.code,
        zone_description: zone.name,
        zone_type: zone.type,
        value_mid_eur_sqm: zone.value,
      },
      geometry,
    }));

    return NextResponse.json({
      type: "FeatureCollection",
      features,
      municipality_id: municipalityId,
      segment,
      source: "demo",
    });
  }

  // Database zones exist but no geometry - generate demo geometries
  const zoneIds = zones.map((z) => z.omi_zone_id);
  const { data: values } = await supabase
    .schema("mart")
    .from("omi_zone_values_semester")
    .select("omi_zone_id, value_mid_eur_sqm, value_min_eur_sqm, value_max_eur_sqm, rent_mid_eur_sqm_month")
    .in("omi_zone_id", zoneIds)
    .eq("property_segment", segment)
    .order("period_id", { ascending: false });

  const latestValues = new Map<string, number | null>();
  for (const v of (values as ZoneValueRow[]) ?? []) {
    if (!latestValues.has(v.omi_zone_id)) {
      latestValues.set(v.omi_zone_id, calculateZoneMetricValue(v, metric));
    }
  }

  // Convert database zones to the format needed for geometry generation
  const zoneData = zones.map((z) => ({
    code: z.zone_code,
    type: z.zone_type?.charAt(0) || "D",
    name: z.zone_description || z.zone_code,
    value: latestValues.get(z.omi_zone_id) ?? 3000,
  }));

  const zoneGeometries = generateDemoZoneGeometries(zoneData, municipalityGeom);

  const features = zones.map((zone, i) => ({
    type: "Feature" as const,
    properties: {
      omi_zone_id: zone.omi_zone_id,
      zone_code: zone.zone_code,
      zone_description: zone.zone_description,
      zone_type: zone.zone_type,
      metric_value: latestValues.get(zone.omi_zone_id) ?? null,
      value_mid_eur_sqm: latestValues.get(zone.omi_zone_id) ?? null,
    },
    geometry: zoneGeometries[i]?.geometry ?? null,
  }));

  const validFeatures = features.filter((f) => f.geometry !== null);

  return NextResponse.json({
    type: "FeatureCollection",
    features: validFeatures,
    municipality_id: municipalityId,
    segment,
    metric,
    source: "demo_geometry",
  });
}
