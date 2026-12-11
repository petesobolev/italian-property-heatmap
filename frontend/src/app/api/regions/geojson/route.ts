import { NextResponse } from "next/server";
import { createSupabaseServerClient } from "@/lib/supabase/server";

export async function GET() {
  const supabase = createSupabaseServerClient();

  // Get regions as GeoJSON via RPC
  const { data, error } = await supabase.rpc("get_regions_geojson");

  if (error) {
    console.error("Error fetching regions:", error);
    return NextResponse.json({
      type: "FeatureCollection",
      features: [],
    });
  }

  // Cache for 1 hour - region boundaries rarely change
  return NextResponse.json(data, {
    headers: {
      "Cache-Control": "public, max-age=3600, stale-while-revalidate=86400",
    },
  });
}
